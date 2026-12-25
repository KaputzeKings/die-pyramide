import { DurableObject } from "cloudflare:workers";

const CORS_HEADERS: Record<string, string> = {
	"Access-Control-Allow-Origin": "*",
	"Access-Control-Allow-Methods": "GET, POST, OPTIONS",
	"Access-Control-Allow-Headers": "Content-Type",
	"Access-Control-Max-Age": "86400",
};

interface PlayerRecord {
	clientId: string;
	name: string;
	teamId: string;
	level: "adult" | "kids";
	joinedAt: number;
}

interface RoomState {
	code: string;
	hostToken: string;
	adminPin: string;
	hostState: Record<string, unknown> | null;
	players: Record<string, PlayerRecord>;
	createdAt: number;
}

interface StreamSubscriber {
	clientId: string;
	isHost: boolean;
	isAdmin: boolean;
	controller: ReadableStreamDefaultController<Uint8Array>;
	pingTimer: ReturnType<typeof setInterval>;
}

interface RpcBasicResult {
	ok: boolean;
	status?: number;
	error?: string;
	delivered?: number;
}

interface RpcCreateResult {
	conflict?: boolean;
	ok?: boolean;
	roomCode?: string;
	hostToken?: string;
	adminPin?: string;
}

interface RpcJoinResult {
	ok: boolean;
	status?: number;
	error?: string;
	stateJson?: string;
}

function jsonResponse(obj: unknown, status = 200): Response {
	return new Response(JSON.stringify(obj), {
		status,
		headers: {
			...CORS_HEADERS,
			"Content-Type": "application/json; charset=utf-8",
			"Cache-Control": "no-store",
		},
	});
}

function makeToken(): string {
	const bytes = new Uint8Array(16);
	crypto.getRandomValues(bytes);
	return Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
}

function makeAdminPin(): string {
	const arr = new Uint16Array(1);
	crypto.getRandomValues(arr);
	return String(1000 + (arr[0] % 9000));
}

function filterPayloadForClient(room: RoomState, clientId: string, isAdmin = false, adminConnected = false) {
	const playersList = Object.values(room.players || {}).map((p) => ({
		clientId: p.clientId,
		name: p.name,
		teamId: p.teamId,
		level: p.level,
		joinedAt: p.joinedAt,
	}));
	const hs = room.hostState || null;
	if (!hs) {
		return { roomCode: room.code, players: playersList, hostState: null, mySecret: null, adminSecret: null, adminConnected };
	}
	const isExplainer = Boolean(hs.explainerClientId && hs.explainerClientId === clientId);
	const { secretForExplainer, publicRound, publicFinal, ...publicHost } = hs;
	return {
		roomCode: room.code,
		players: playersList,
		hostState: {
			...publicHost,
			currentRound: publicRound ?? null,
			finalRound: publicFinal ?? null,
		},
		mySecret: isExplainer ? (secretForExplainer ?? null) : null,
		adminSecret: isAdmin ? (secretForExplainer ?? null) : null,
		adminConnected,
	};
}

/**
 * RoomDO coordinates one 4-digit Die Pyramide quiz room using SQLite storage
 * and pushes live filtered SSE updates to host and guest mobile devices.
 */
export class RoomDO extends DurableObject {
	private streams = new Map<string, StreamSubscriber>();
	private room: RoomState | null = null;

	constructor(ctx: DurableObjectState, env: Cloudflare.Env) {
		super(ctx, env);
		void this.ctx.blockConcurrencyWhile(async () => {
			this.ctx.storage.sql.exec(`
				CREATE TABLE IF NOT EXISTS room_state (
					id INTEGER PRIMARY KEY CHECK (id = 1),
					data TEXT NOT NULL
				)
			`);
			const rows = this.ctx.storage.sql
				.exec<{ data: string }>("SELECT data FROM room_state WHERE id = 1")
				.toArray();
			if (rows.length > 0) {
				try {
					this.room = JSON.parse(rows[0].data) as RoomState;
				} catch {
					this.room = null;
				}
			}
		});
	}

	private saveRoom(room: RoomState): void {
		const serialized = JSON.stringify(room);
		this.ctx.storage.sql.exec(
			"INSERT INTO room_state (id, data) VALUES (1, ?) ON CONFLICT(id) DO UPDATE SET data = excluded.data",
			serialized,
		);
		this.room = room;
	}

	private hasConnectedAdmin(): boolean {
		for (const sub of this.streams.values()) {
			if (sub.isAdmin) return true;
		}
		return false;
	}

	private broadcastState(): void {
		if (!this.room) return;
		const enc = new TextEncoder();
		const adminConnected = this.hasConnectedAdmin();
		for (const [sid, sub] of this.streams.entries()) {
			const payload = filterPayloadForClient(this.room, sub.clientId, sub.isAdmin, adminConnected);
			const chunk = enc.encode(`event: state\ndata: ${JSON.stringify(payload)}\n\n`);
			try {
				sub.controller.enqueue(chunk);
			} catch {
				this.dropStream(sid);
			}
		}
	}

	private dropStream(sid: string): void {
		const sub = this.streams.get(sid);
		if (!sub) return;
		const wasAdmin = sub.isAdmin;
		clearInterval(sub.pingTimer);
		this.streams.delete(sid);
		try {
			sub.controller.close();
		} catch {
			// Stream already closed
		}
		if (wasAdmin && this.room) {
			this.broadcastState();
		}
	}

	override async alarm(): Promise<void> {
		for (const sid of Array.from(this.streams.keys())) {
			this.dropStream(sid);
		}
		this.ctx.storage.sql.exec("DELETE FROM room_state WHERE id = 1");
		this.room = null;
	}

	async createRoom(code: string, hostStateJson: string): Promise<RpcCreateResult> {
		const now = Date.now();
		const expired = !this.room || now - (this.room.createdAt || 0) > 12 * 3600 * 1000;
		if (!expired) {
			return { conflict: true };
		}
		let parsedHostState: Record<string, unknown> | null = null;
		try {
			parsedHostState = hostStateJson ? (JSON.parse(hostStateJson) as Record<string, unknown>) : null;
		} catch {
			parsedHostState = null;
		}
		const hostToken = makeToken();
		const adminPin = makeAdminPin();
		const room: RoomState = {
			code,
			hostToken,
			adminPin,
			hostState: parsedHostState,
			players: {},
			createdAt: now,
		};
		this.saveRoom(room);
		await this.ctx.storage.setAlarm(now + 12 * 3600 * 1000);
		console.log(JSON.stringify({ event: "room_created", code }));
		return { ok: true, roomCode: code, hostToken, adminPin };
	}

	async authAdmin(rawPin: string): Promise<RpcJoinResult> {
		if (!this.room) {
			return { ok: false, status: 404, error: "Raum nicht gefunden oder bereits geschlossen" };
		}
		const pin = String(rawPin ?? "").replace(/\D/g, "").trim();
		if (!pin || pin !== this.room.adminPin) {
			return { ok: false, status: 403, error: "Falscher Admin-PIN" };
		}
		return {
			ok: true,
			stateJson: JSON.stringify(filterPayloadForClient(this.room, "__admin__", true, true)),
		};
	}

	async sendAdminCommand(rawPin: string, cmd: string, payloadJson: string): Promise<RpcBasicResult> {
		if (!this.room) {
			return { ok: false, status: 404, error: "Raum nicht gefunden" };
		}
		const pin = String(rawPin ?? "").replace(/\D/g, "").trim();
		if (!pin || pin !== this.room.adminPin) {
			return { ok: false, status: 403, error: "Ungültiger Admin-PIN" };
		}
		let payload: unknown = {};
		try {
			payload = payloadJson ? JSON.parse(payloadJson) : {};
		} catch {
			payload = {};
		}
		const enc = new TextEncoder();
		const chunk = enc.encode(
			`event: admin_cmd\ndata: ${JSON.stringify({ cmd: String(cmd || ""), payload, ts: Date.now() })}\n\n`,
		);
		let delivered = 0;
		for (const [sid, sub] of Array.from(this.streams.entries())) {
			if (!sub.isHost) continue;
			try {
				sub.controller.enqueue(chunk);
				delivered++;
			} catch {
				this.dropStream(sid);
			}
		}
		return { ok: true, delivered };
	}

	async updateHostState(hostToken: string, hostStateJson: string): Promise<RpcBasicResult> {
		if (!this.room) return { ok: false, status: 404, error: "Raum nicht gefunden" };
		if (!hostToken || hostToken !== this.room.hostToken) {
			return { ok: false, status: 403, error: "Ungültiger Host-Token" };
		}
		let parsedHostState: Record<string, unknown> | null = null;
		try {
			parsedHostState = hostStateJson ? (JSON.parse(hostStateJson) as Record<string, unknown>) : null;
		} catch {
			parsedHostState = null;
		}
		this.saveRoom({ ...this.room, hostState: parsedHostState });
		this.broadcastState();
		return { ok: true };
	}

	async joinPlayer(
		rawClientId: string,
		rawName?: string,
		rawTeamId?: string,
		rawLevel?: string,
	): Promise<RpcJoinResult> {
		if (!this.room) {
			return { ok: false, status: 404, error: "Raum nicht gefunden oder bereits geschlossen" };
		}
		const clientId = String(rawClientId ?? "").trim().slice(0, 64);
		if (!clientId) return { ok: false, status: 400, error: "Fehlende clientId" };

		const players = { ...(this.room.players || {}) };
		const prev = players[clientId];
		const nextName =
			rawName !== undefined ? String(rawName).trim().slice(0, 28) : (prev?.name ?? "");
		const nextTeamId =
			rawTeamId !== undefined ? String(rawTeamId).trim() : (prev?.teamId ?? "t1");
		const nextLevel: "adult" | "kids" =
			rawLevel === "kids" || rawLevel === "adult" ? rawLevel : (prev?.level ?? "adult");

		players[clientId] = {
			clientId,
			name: nextName,
			teamId: nextTeamId,
			level: nextLevel,
			joinedAt: prev?.joinedAt || Date.now(),
		};

		const nextRoom: RoomState = { ...this.room, players };
		this.saveRoom(nextRoom);
		this.broadcastState();
		return { ok: true, stateJson: JSON.stringify(filterPayloadForClient(nextRoom, clientId)) };
	}

	async leavePlayer(rawClientId: string): Promise<RpcBasicResult> {
		if (!this.room) return { ok: true };
		const clientId = String(rawClientId ?? "").trim().slice(0, 64);
		if (!clientId) return { ok: true };
		if (this.room.players && this.room.players[clientId]) {
			const players = { ...this.room.players };
			delete players[clientId];
			this.saveRoom({ ...this.room, players });
			this.broadcastState();
		}
		return { ok: true };
	}

	async assignPlayerTeams(hostToken: string, assignmentsJson: string): Promise<RpcBasicResult> {
		if (!this.room) return { ok: false, status: 404, error: "Raum nicht gefunden" };
		if (!hostToken || hostToken !== this.room.hostToken) {
			return { ok: false, status: 403, error: "Ungültiger Host-Token" };
		}
		let map: Record<string, string> = {};
		try {
			map = assignmentsJson ? (JSON.parse(assignmentsJson) as Record<string, string>) : {};
		} catch {
			map = {};
		}
		const players = { ...(this.room.players || {}) };
		let updated = 0;
		for (const [cid, teamId] of Object.entries(map)) {
			if (players[cid]) {
				players[cid] = { ...players[cid], teamId: String(teamId ?? "") };
				updated++;
			}
		}
		this.saveRoom({ ...this.room, players });
		this.broadcastState();
		return { ok: true, delivered: updated };
	}

	async closeRoom(hostToken: string): Promise<RpcBasicResult> {
		if (!this.room) return { ok: true };
		if (!hostToken || hostToken !== this.room.hostToken) {
			return { ok: false, status: 403, error: "Ungültiger Host-Token" };
		}
		const enc = new TextEncoder();
		const msg = enc.encode('event: closed\ndata: {"reason":"closed"}\n\n');
		for (const [sid, sub] of Array.from(this.streams.entries())) {
			try {
				sub.controller.enqueue(msg);
			} catch {
				// Ignore closed controller
			}
			this.dropStream(sid);
		}
		this.ctx.storage.sql.exec("DELETE FROM room_state WHERE id = 1");
		this.room = null;
		await this.ctx.storage.deleteAlarm();
		console.log(JSON.stringify({ event: "room_closed" }));
		return { ok: true };
	}

	override async fetch(request: Request): Promise<Response> {
		const url = new URL(request.url);
		if (url.pathname !== "/api/stream") {
			return jsonResponse({ ok: false, error: "Not found" }, 404);
		}
		if (!this.room) {
			return jsonResponse({ ok: false, error: "Raum nicht gefunden" }, 404);
		}
		const clientId = url.searchParams.get("clientId") || "";
		const hostToken = url.searchParams.get("hostToken") || "";
		const adminPin = (url.searchParams.get("adminPin") || "").replace(/\D/g, "");
		const isHost = Boolean(hostToken && hostToken === this.room.hostToken);
		const isAdmin = Boolean(adminPin && adminPin === this.room.adminPin);
		const sid = makeToken();
		const enc = new TextEncoder();

		const stream = new ReadableStream<Uint8Array>({
			start: (controller) => {
				const pingTimer = setInterval(() => {
					try {
						controller.enqueue(enc.encode(": ping\n\n"));
					} catch {
						this.dropStream(sid);
					}
				}, 20000);
				this.streams.set(sid, { clientId, isHost, isAdmin, controller, pingTimer });
				const adminConnected = this.hasConnectedAdmin();
				const initial = filterPayloadForClient(this.room!, clientId, isAdmin, adminConnected);
				controller.enqueue(enc.encode(`event: state\ndata: ${JSON.stringify(initial)}\n\n`));
				if (isAdmin) {
					// Notify host immediately that Admin-Handy connected
					this.broadcastState();
				}
			},
			cancel: () => {
				this.dropStream(sid);
			},
		});

		return new Response(stream, {
			status: 200,
			headers: {
				...CORS_HEADERS,
				"Content-Type": "text/event-stream; charset=utf-8",
				"Cache-Control": "no-cache, no-store, must-revalidate",
				"X-Accel-Buffering": "no",
			},
		});
	}
}

export default {
	async fetch(request: Request, _env: unknown, ctx: ExecutionContext): Promise<Response> {
		if (request.method === "OPTIONS") {
			return new Response(null, { status: 204, headers: CORS_HEADERS });
		}

		const url = new URL(request.url);
		const path = url.pathname;
		const rooms = (ctx.exports as unknown as { RoomDO: DurableObjectNamespace<RoomDO> }).RoomDO;

		if (request.method === "GET" && path === "/api/ping") {
			return jsonResponse({ ok: true, mode: "cloudflare-do" });
		}

		if (request.method === "POST" && path === "/api/room/create") {
			let body: Record<string, unknown> = {};
			try {
				body = (await request.json()) as Record<string, unknown>;
			} catch {
				body = {};
			}
			const requested = String(body.roomCode ?? "").replace(/\D/g, "");
			for (let i = 0; i < 8; i++) {
				const code =
					i === 0 && requested.length === 4
						? requested
						: String(1000 + Math.floor(Math.random() * 9000));
				const stub = rooms.getByName(code);
				const hostStateJson = body.hostState ? JSON.stringify(body.hostState) : "";
				const res = await stub.createRoom(code, hostStateJson);
				if (!res.conflict) return jsonResponse(res, 200);
			}
			return jsonResponse({ ok: false, error: "Kein freier Raumcode verfügbar" }, 503);
		}

		if (request.method === "POST" && path === "/api/room/host-state") {
			let body: Record<string, unknown>;
			try {
				body = (await request.json()) as Record<string, unknown>;
			} catch {
				return jsonResponse({ ok: false, error: "Ungültiges JSON" }, 400);
			}
			const code = String(body.roomCode ?? "").replace(/\D/g, "");
			if (code.length < 4) return jsonResponse({ ok: false, error: "Ungültiger Raumcode" }, 400);
			const stub = rooms.getByName(code);
			const hostStateJson = body.hostState ? JSON.stringify(body.hostState) : "";
			const res = await stub.updateHostState(String(body.hostToken ?? ""), hostStateJson);
			return jsonResponse(res, res.status || (res.ok ? 200 : 400));
		}

		if (request.method === "POST" && path === "/api/room/join") {
			let body: Record<string, unknown>;
			try {
				body = (await request.json()) as Record<string, unknown>;
			} catch {
				return jsonResponse({ ok: false, error: "Ungültiges JSON" }, 400);
			}
			const code = String(body.roomCode ?? "").replace(/\D/g, "");
			if (code.length < 4) {
				return jsonResponse({ ok: false, error: "Bitte 4-stelligen Raum-Code eingeben" }, 400);
			}
			const stub = rooms.getByName(code);
			const res = await stub.joinPlayer(
				String(body.clientId ?? ""),
				body.name !== undefined ? String(body.name) : undefined,
				body.teamId !== undefined ? String(body.teamId) : undefined,
				body.level !== undefined ? String(body.level) : undefined,
			);
			if (!res.ok) {
				return jsonResponse({ ok: false, error: res.error }, res.status || 400);
			}
			return jsonResponse({ ok: true, state: res.stateJson ? JSON.parse(res.stateJson) : null }, 200);
		}

		if (request.method === "POST" && path === "/api/room/leave") {
			let body: Record<string, unknown>;
			try {
				body = (await request.json()) as Record<string, unknown>;
			} catch {
				return jsonResponse({ ok: false, error: "Ungültiges JSON" }, 400);
			}
			const code = String(body.roomCode ?? "").replace(/\D/g, "");
			if (code.length < 4) return jsonResponse({ ok: true }, 200);
			const stub = rooms.getByName(code);
			const res = await stub.leavePlayer(String(body.clientId ?? ""));
			return jsonResponse(res, 200);
		}

		if (request.method === "POST" && path === "/api/room/admin-auth") {
			let body: Record<string, unknown>;
			try {
				body = (await request.json()) as Record<string, unknown>;
			} catch {
				return jsonResponse({ ok: false, error: "Ungültiges JSON" }, 400);
			}
			const code = String(body.roomCode ?? "").replace(/\D/g, "");
			if (code.length < 4) {
				return jsonResponse({ ok: false, error: "Bitte 4-stelligen Raum-Code eingeben" }, 400);
			}
			const stub = rooms.getByName(code);
			const res = await stub.authAdmin(String(body.adminPin ?? ""));
			if (!res.ok) {
				return jsonResponse({ ok: false, error: res.error }, res.status || 403);
			}
			return jsonResponse({ ok: true, state: res.stateJson ? JSON.parse(res.stateJson) : null }, 200);
		}

		if (request.method === "POST" && path === "/api/room/admin-cmd") {
			let body: Record<string, unknown>;
			try {
				body = (await request.json()) as Record<string, unknown>;
			} catch {
				return jsonResponse({ ok: false, error: "Ungültiges JSON" }, 400);
			}
			const code = String(body.roomCode ?? "").replace(/\D/g, "");
			if (code.length < 4) {
				return jsonResponse({ ok: false, error: "Ungültiger Raum-Code" }, 400);
			}
			const stub = rooms.getByName(code);
			const payloadJson = body.payload !== undefined ? JSON.stringify(body.payload) : "{}";
			const res = await stub.sendAdminCommand(
				String(body.adminPin ?? ""),
				String(body.cmd ?? ""),
				payloadJson,
			);
			return jsonResponse(res, res.status || (res.ok ? 200 : 400));
		}

		if (request.method === "POST" && path === "/api/room/assign-teams") {
			let body: Record<string, unknown>;
			try {
				body = (await request.json()) as Record<string, unknown>;
			} catch {
				return jsonResponse({ ok: false, error: "Ungültiges JSON" }, 400);
			}
			const code = String(body.roomCode ?? "").replace(/\D/g, "");
			if (code.length < 4) return jsonResponse({ ok: false, error: "Ungültiger Raumcode" }, 400);
			const stub = rooms.getByName(code);
			const assignmentsJson = body.assignments ? JSON.stringify(body.assignments) : "{}";
			const res = await stub.assignPlayerTeams(String(body.hostToken ?? ""), assignmentsJson);
			return jsonResponse(res, res.status || (res.ok ? 200 : 400));
		}

		if (request.method === "POST" && path === "/api/room/close") {
			let body: Record<string, unknown>;
			try {
				body = (await request.json()) as Record<string, unknown>;
			} catch {
				return jsonResponse({ ok: false, error: "Ungültiges JSON" }, 400);
			}
			const code = String(body.roomCode ?? "").replace(/\D/g, "");
			if (code.length < 4) return jsonResponse({ ok: false, error: "Ungültiger Raumcode" }, 400);
			const stub = rooms.getByName(code);
			const res = await stub.closeRoom(String(body.hostToken ?? ""));
			return jsonResponse(res, res.status || (res.ok ? 200 : 400));
		}

		if (request.method === "GET" && path === "/api/stream") {
			const code = String(url.searchParams.get("room") || "").replace(/\D/g, "");
			if (code.length < 4) return jsonResponse({ ok: false, error: "Ungültiger Raumcode" }, 400);
			const stub = rooms.getByName(code);
			return stub.fetch(request);
		}

		return jsonResponse({ ok: false, error: "Not found" }, 404);
	},
} satisfies ExportedHandler;
