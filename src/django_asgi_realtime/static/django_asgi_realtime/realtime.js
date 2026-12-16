// Client for django-asgi-realtime's multiplexed endpoint. No dependencies.
//
//   import { Realtime } from "/static/django_asgi_realtime/realtime.js";
//
//   const realtime = new Realtime("/realtime/");
//   const room = realtime.subscribe("chat:42", {
//     onMessage: (data) => console.log(data),
//     onPresence: (users) => console.log(users),
//   });
//   await room.ready;
//   await room.publish({ text: "hi" });
//
// The connection reconnects by itself (exponential backoff with jitter) and
// re-subscribes with the id of the last message seen, so the server can
// replay what was missed while offline. If it cannot, onGap is called.

const SUBPROTOCOL = "django-asgi-realtime.v1";

function websocketUrl(url) {
	if (/^wss?:\/\//.test(url)) return url;
	const base = new URL(url, globalThis.location?.href);
	base.protocol = base.protocol === "https:" ? "wss:" : "ws:";
	return base.toString();
}

export class Presence {
	constructor() {
		this.state = {};
	}

	setState(state) {
		this.state = state;
	}

	applyDiff({ joins = {}, leaves = {} }) {
		for (const [key, { metas }] of Object.entries(joins)) {
			const current = this.state[key]?.metas ?? [];
			const known = new Set(current.map((meta) => meta.ref));
			this.state[key] = { metas: [...current, ...metas.filter((meta) => !known.has(meta.ref))] };
		}
		for (const [key, { metas }] of Object.entries(leaves)) {
			const gone = new Set(metas.map((meta) => meta.ref));
			const remaining = (this.state[key]?.metas ?? []).filter((meta) => !gone.has(meta.ref));
			if (remaining.length) this.state[key] = { metas: remaining };
			else delete this.state[key];
		}
	}

	list() {
		return Object.entries(this.state).map(([key, { metas }]) => ({ key, metas }));
	}
}

export class Subscription {
	constructor(realtime, topic, { since, onMessage, onPresence, onError, onJoin, onGap } = {}) {
		this.realtime = realtime;
		this.topic = topic;
		this.onMessage = onMessage ?? (() => {});
		this.onPresence = onPresence ?? (() => {});
		this.onError = onError ?? ((error) => console.error(error));
		// Called on every (re)subscription with the server's reply, e.g.
		// {recovered: 3, complete: true} after replaying 3 messages missed
		// while offline.
		this.onJoin = onJoin ?? (() => {});
		// Called when missed messages could not be replayed (too many, or
		// already deleted): reload the state, live messages keep coming.
		this.onGap = onGap ?? (() => {});
		// The last message id seen. Pass the server's alast_id() as `since`
		// to also get what was published between rendering and subscribing.
		this.lastId = since ?? null;
		this.presence = new Presence();
		this.active = true;
		this.ready = new Promise((resolve, reject) => {
			this._resolveReady = resolve;
			this._rejectReady = reject;
		});
		this.ready.catch(() => {});
	}

	publish(data) {
		return this.realtime._request({ op: "publish", topic: this.topic, data });
	}

	async unsubscribe() {
		this.active = false;
		this.realtime._subscriptions.delete(this.topic);
		if (this.realtime.connected) {
			await this.realtime._request({ op: "unsubscribe", topic: this.topic });
		}
	}

	_join() {
		const request = { op: "subscribe", topic: this.topic };
		if (this.lastId !== null) request.since = this.lastId;
		this.realtime
			._request(request)
			.then((response) => {
				this._resolveReady(response);
				this.onJoin(response);
				if (response.complete === false) this.onGap(response);
			})
			.catch((error) => {
				if (error.disconnected) return; // retried after reconnecting
				this.active = false;
				this.realtime._subscriptions.delete(this.topic);
				this._rejectReady(error);
				this.onError(error);
			});
	}

	_handle(frame) {
		if (frame.op === "message") {
			if (frame.id !== null && frame.id !== undefined) this.lastId = frame.id;
			this.onMessage(frame.data, frame);
		} else if (frame.op === "presence_state") {
			this.presence.setState(frame.state);
			this.onPresence(this.presence.list());
		} else if (frame.op === "presence_diff") {
			this.presence.applyDiff(frame);
			this.onPresence(this.presence.list());
		}
	}
}

export class RealtimeError extends Error {
	constructor(reason, { disconnected = false } = {}) {
		super(reason);
		this.reason = reason;
		this.disconnected = disconnected;
	}
}

export class Realtime {
	constructor(
		url,
		{
			minDelay = 500,
			maxDelay = 15000,
			pingInterval = 25000,
			requestTimeout = 10000,
			WebSocket = globalThis.WebSocket,
		} = {},
	) {
		this.url = websocketUrl(url);
		this.options = { minDelay, maxDelay, pingInterval, requestTimeout };
		this.WebSocket = WebSocket;
		this.connected = false;
		this._subscriptions = new Map();
		this._pending = new Map();
		this._refs = 0;
		this._attempt = 0;
		this._closedByUser = false;
		this._listeners = { open: [], close: [] };
		this._connect();
	}

	subscribe(topic, handlers = {}) {
		if (this._subscriptions.has(topic)) return this._subscriptions.get(topic);
		const subscription = new Subscription(this, topic, handlers);
		this._subscriptions.set(topic, subscription);
		if (this.connected) subscription._join();
		return subscription;
	}

	on(event, callback) {
		this._listeners[event].push(callback);
		return this;
	}

	close() {
		this._closedByUser = true;
		clearTimeout(this._reconnectTimer);
		this._ws?.close(1000);
	}

	// Internals.

	_connect() {
		const ws = new this.WebSocket(this.url, [SUBPROTOCOL]);
		this._ws = ws;
		ws.onopen = () => {
			this.connected = true;
			this._attempt = 0;
			this._startPing();
			for (const subscription of this._subscriptions.values()) subscription._join();
			for (const callback of this._listeners.open) callback();
		};
		ws.onmessage = (event) => this._onFrame(JSON.parse(event.data));
		ws.onclose = (event) => this._onClose(event);
		ws.onerror = () => {}; // onclose follows and handles reconnection
	}

	_onFrame(frame) {
		if (frame.op === "reply") {
			const pending = this._pending.get(frame.ref);
			if (!pending) return;
			this._pending.delete(frame.ref);
			clearTimeout(pending.timer);
			if (frame.status === "ok") pending.resolve(frame.response);
			else pending.reject(new RealtimeError(frame.response?.reason ?? "error"));
			return;
		}
		this._subscriptions.get(frame.topic)?._handle(frame);
	}

	_onClose(event) {
		const wasConnected = this.connected;
		this.connected = false;
		clearInterval(this._pingTimer);
		for (const pending of this._pending.values()) {
			clearTimeout(pending.timer);
			pending.reject(new RealtimeError("disconnected", { disconnected: true }));
		}
		this._pending.clear();
		if (wasConnected) for (const callback of this._listeners.close) callback(event);
		if (this._closedByUser) return;
		// Full jitter: spread reconnections so a restart is not a stampede.
		const ceiling = Math.min(this.options.maxDelay, this.options.minDelay * 2 ** this._attempt);
		this._attempt += 1;
		this._reconnectTimer = setTimeout(() => this._connect(), Math.random() * ceiling);
	}

	_request(request) {
		if (!this.connected) {
			return Promise.reject(new RealtimeError("disconnected", { disconnected: true }));
		}
		const ref = String(++this._refs);
		return new Promise((resolve, reject) => {
			const timer = setTimeout(() => {
				this._pending.delete(ref);
				reject(new RealtimeError("timeout"));
			}, this.options.requestTimeout);
			this._pending.set(ref, { resolve, reject, timer });
			this._ws.send(JSON.stringify({ ...request, ref }));
		});
	}

	_startPing() {
		clearInterval(this._pingTimer);
		this._pingTimer = setInterval(() => {
			// A dead connection (no reply in time) is closed and reopened.
			this._request({ op: "ping" }).catch((error) => {
				if (!error.disconnected) this._ws.close(4000, "ping timeout");
			});
		}, this.options.pingInterval);
	}
}
