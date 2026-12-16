// End-to-end scenario for realtime.js, run by tests/test_js_client.py.
import { Realtime } from "../../src/django_asgi_realtime/static/django_asgi_realtime/realtime.js";

const url = process.argv[2];
const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
async function until(condition, timeout = 5000) {
	const deadline = Date.now() + timeout;
	while (!condition()) {
		if (Date.now() > deadline) throw new Error(`timeout waiting for ${condition}`);
		await wait(10);
	}
}

// Deterministic backoff: always wait the full ceiling (minDelay at first).
Math.random = () => 1;

const result = {};
const a = new Realtime(url, { minDelay: 50 });
const b = new Realtime(url, { minDelay: 300 });
const bMessages = [];
const bJoins = [];
let bPresence = [];

const aRoom = a.subscribe("chat:e2e");
const bRoom = b.subscribe("chat:e2e", {
	onMessage: (data) => bMessages.push(data.text),
	onPresence: (users) => (bPresence = users),
	onJoin: (response) => bJoins.push(response),
});
await Promise.all([aRoom.ready, bRoom.ready]);
await until(() => bPresence.length === 1 && bPresence[0].metas.length === 2);
result.presence = bPresence.map((user) => [user.key, user.metas.length]);

const aRoomIds = [(await aRoom.publish({ text: "one" })).id];
await until(() => bMessages.length === 1);

// The network drops b's connection; a keeps publishing meanwhile.
b._ws.close();
await until(() => !b.connected);
await aRoom.publish({ text: "two" });
await until(() => bJoins.length === 2);
await aRoom.publish({ text: "three" });
await until(() => bMessages.length === 3);
result.messages = [...bMessages];
result.rejoin = bJoins[1];

// A page rendered after "one" passes its id as `since`: it gets what was
// published before it subscribed.
const cMessages = [];
const c = new Realtime(url, { minDelay: 50 });
const cRoom = c.subscribe("chat:e2e", {
	since: aRoomIds[0],
	onMessage: (data) => cMessages.push(data.text),
});
result.since = await cRoom.ready;
await until(() => cMessages.length === 2);
result.sinceMessages = [...cMessages];
c.close();

// More missed messages than HISTORY_LIMIT (100): none is replayed, onGap
// tells the page to reload, and live messages keep coming.
const first = await aRoom.publish({ text: "seen" });
for (let index = 0; index < 101; index++) await aRoom.publish({ text: `missed ${index}` });
const dMessages = [];
const dGaps = [];
const d = new Realtime(url, { minDelay: 50 });
const dRoom = d.subscribe("chat:e2e", {
	since: first.id,
	onMessage: (data) => dMessages.push(data.text),
	onGap: (reply) => dGaps.push(reply),
});
await dRoom.ready;
await aRoom.publish({ text: "live" });
await until(() => dMessages.length === 1);
result.gaps = dGaps;
result.afterGap = dMessages;
d.close();

for (const topic of ["chat:private", "nope:1"]) {
	try {
		await a.subscribe(topic, { onError: () => {} }).ready;
		result[topic] = "ok";
	} catch (error) {
		result[topic] = error.reason;
	}
}

const publishWithoutSubscribing = await a
	._request({ op: "publish", topic: "chat:other", data: {} })
	.catch((error) => error.reason);
result.notSubscribed = publishWithoutSubscribing;

a.close();
b.close();
console.log(JSON.stringify(result));
process.exit(0);
