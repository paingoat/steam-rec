import { MOCK_MODELS, mockBecause, mockCatalog, mockForTags, mockForUser, mockGame, mockHistory } from "./mock";
import type {
  BecauseResult,
  GameDetail,
  HistoryResult,
  Model,
  ModelInfo,
  ModelsResponse,
  RecResult,
  UserCheck,
} from "./types";

// Khi backend FastAPI sẵn sàng, đặt NEXT_PUBLIC_API_URL (ví dụ http://localhost:8000).
// Chưa đặt thì dùng dữ liệu giả để dựng giao diện.
const API_URL = process.env.NEXT_PUBLIC_API_URL;
export const USING_MOCK = !API_URL;

// User có top-K v4.1 (run 20261207T160150Z-1aed5df-v3full). Khi có backend, login lấy từ /api/health (known_sample).
export const SAMPLE_USERS = [625, 671, 1004, 1125];
// Danh sách model lấy từ manifest của bundle (GET /api/models), không hardcode
export async function getModels(): Promise<ModelsResponse> {
  if (!API_URL) return MOCK_MODELS;
  return get<ModelsResponse>("/api/models");
}

// ?model=... hợp lệ nếu có trong manifest, ngược lại dùng hệ mặc định
export function parseModel(raw: unknown, ms: ModelsResponse): Model {
  return typeof raw === "string" && ms.models.some((m) => m.name === raw) ? raw : ms.default;
}

// Nhãn hiển thị của "source" một dòng gợi ý: tên model, hoặc "<model>-backfill"
export function sourceLabel(source: string, models: ModelInfo[]): string {
  const base = source.replace(/-backfill$/, "");
  const m = models.find((x) => x.name === base);
  const label = m?.label ?? (base === "popularity" ? "Popularity" : base === "cb-tags" ? "Content (tags)" : base);
  return source.endsWith("-backfill") ? `${label} (backfill)` : label;
}

async function get<T>(path: string): Promise<T> {
  const res = await fetch(`${API_URL}${path}`, { cache: "no-store" });
  if (!res.ok) throw new Error(`API ${path} -> ${res.status}`);
  return res.json() as Promise<T>;
}

// User mẫu cho trang login: lấy từ run đang chạy để không lệch khi đổi run
export async function getSampleUsers(): Promise<number[]> {
  if (!API_URL) return SAMPLE_USERS;
  try {
    const h = await get<{ known_sample?: number[] }>("/api/health");
    return h.known_sample?.length ? h.known_sample : SAMPLE_USERS;
  } catch {
    return SAMPLE_USERS;
  }
}

export async function checkUser(userId: number): Promise<UserCheck> {
  if (!API_URL) return { user_id: userId, known: SAMPLE_USERS.includes(userId) };
  return get<UserCheck>(`/api/users/${userId}`);
}

// Tính năng [1]: top-K precomputed cho user (fallback popularity nếu user không có top-K)
export async function getRecommendations(userId: number, model: Model): Promise<RecResult> {
  if (!API_URL) return mockForUser(userId, model, SAMPLE_USERS.includes(userId));
  return get<RecResult>(`/api/recommend/${userId}?model=${model}`);
}

// Lịch sử chơi/review của user (trước 01/11/2022): sort = "recent" | "hours"
export async function getHistory(userId: number, sort: "recent" | "hours" = "recent"): Promise<HistoryResult> {
  if (!API_URL) return mockHistory(userId, sort);
  return get<HistoryResult>(`/api/users/${userId}/history?sort=${sort}`);
}

// "Because you played X": game chơi nhiều giờ nhất và game review tích cực gần nhất
export async function getBecause(userId: number): Promise<BecauseResult> {
  if (!API_URL) return mockBecause(userId);
  return get<BecauseResult>(`/api/because/${userId}?k=12`);
}

// Event mới của user ("I just played this"): backend gửi vào Kafka steam.web.events, feed được re-rank theo rule
export async function postEvent(userId: number, appId: number, liked: boolean): Promise<void> {
  if (!API_URL) return;
  const res = await fetch(`${API_URL}/api/events`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ user_id: userId, app_id: appId, is_recommended: liked }),
    cache: "no-store",
  });
  if (!res.ok) throw new Error(`API /api/events -> ${res.status}`);
}

export async function clearEvents(userId: number): Promise<void> {
  if (!API_URL) return;
  await fetch(`${API_URL}/api/users/${userId}/events`, { method: "DELETE", cache: "no-store" });
}

// Một game trong catalog; null nếu app_id không có
export async function getGame(appId: number): Promise<GameDetail | null> {
  if (!API_URL) return mockGame(appId);
  const res = await fetch(`${API_URL}/api/games/${appId}`, { cache: "no-store" });
  if (res.status === 404) return null;
  if (!res.ok) throw new Error(`API /api/games/${appId} -> ${res.status}`);
  return res.json() as Promise<GameDetail>;
}

// Tính năng [2]: tags của game -> for_new_user(tags), đã loại chính game đó
export async function getSimilar(game: GameDetail): Promise<RecResult> {
  if (!API_URL) return mockForTags(game.tags, game.app_id);
  return get<RecResult>(`/api/games/${game.app_id}/similar`);
}

// Cold-start theo tag người dùng chọn
export async function recommendByTags(tags: string[]): Promise<RecResult> {
  if (!API_URL) return mockForTags(tags);
  return get<RecResult>(`/api/recommend/tags?${tags.map((t) => `tags=${encodeURIComponent(t)}`).join("&")}`);
}

// Genre của Steam (token "g_action"...). Gửi lại nguyên dạng qua recommendByTags như tag thường.
export async function getGenres(): Promise<string[]> {
  if (!API_URL) return MOCK_GENRES;
  return get<string[]>("/api/genres");
}

const MOCK_GENRES = ["g_action", "g_adventure", "g_casual", "g_indie", "g_rpg", "g_simulation", "g_strategy"];

// demo.tag_vocab không gồm token g_/c_: tag đã chuẩn hóa (lowercase, "_" thay space/"-")
export async function getTags(): Promise<string[]> {
  if (!API_URL) {
    const all = mockCatalog().flatMap((g) => g.tags.map(normTag));
    return [...new Set(all)].sort();
  }
  return get<string[]>("/api/tags");
}

export function normTag(t: string): string {
  return t.trim().toLowerCase().replace(/[ -]/g, "_");
}

const UPPER = new Set(["rpg", "jrpg", "arpg", "crpg", "fps", "mmo", "mmorpg", "pvp", "pve", "vr", "rts", "moba", "2d", "3d", "4x"]);

// "open_world" -> "Open World", "rpg" -> "RPG", "co_op" -> "Co-op", "g_action" -> "Action" để hiển thị
export function prettyTag(t: string): string {
  t = t.replace(/^[gc]_/, "");
  if (t === "co_op") return "Co-op";
  return t
    .split("_")
    .map((w) => (UPPER.has(w) ? w.toUpperCase() : w.charAt(0).toUpperCase() + w.slice(1)))
    .join(" ");
}

// Tìm game theo tên trong catalog (adapter của backend lọc demo.games)
export async function searchGames(q: string): Promise<GameDetail[]> {
  if (!API_URL) {
    const needle = q.trim().toLowerCase();
    return mockCatalog().filter((g) => g.title.toLowerCase().includes(needle));
  }
  return get<GameDetail[]>(`/api/games?q=${encodeURIComponent(q)}`);
}

export function steamStoreUrl(appId: number): string {
  return `https://store.steampowered.com/app/${appId}/`;
}

export function steamHeader(appId: number): string {
  return `https://cdn.cloudflare.steamstatic.com/steam/apps/${appId}/header.jpg`;
}
