// Khớp với output của steam_rec.serving.demo.Demo (xem docs/web-demo.md)

// Tên một hệ trong manifest của serving bundle v4.1 (GET /api/models); h1 = SASRec + 0.25·EASE là hệ mặc định.
// Không hardcode danh sách: thêm model chỉ cần export bundle + manifest.
export type Model = string;

// Một mục registry của manifest (web/backend/main.py: model_info)
export interface ModelInfo {
  name: Model;
  label: string;
  group: string; // hybrid | collaborative | content | popularity | legacy
  description: string;
  default: boolean;
  order: number;
  offline_test_B: { warm: number; full: number; cold: number; "recall@20_full"?: number | null } | null;
  hit_rate: number | null; // hit-rate tham chiếu khi phát lại replay Kafka
  cold_share: number | null; // tỉ lệ game ngoài index CF trong top-20
}

export interface ModelsResponse {
  default: Model;
  run_id: string;
  groups: string[];
  models: ModelInfo[];
}

export interface RecItem {
  rank: number;
  app_id: number;
  title: string;
  score: number | null; // null với top-K v4.1 (file nguồn không có score); có số với cold-start theo tag
  rating: string;
  tags: string[]; // tối đa 5
  source: string; // ví dụ "h1", "pop_recent_ext-backfill", "cb-tags"
  indexed?: boolean; // false = game mới ra, nằm ngoài index CF (catalog mở rộng)
  // Demo không trả 2 trường này; adapter của backend lấy thêm từ demo.games
  price_final?: number;
  positive_ratio?: number; // 0-100
  // re-ranking theo event mới (web/backend/rerank.py): hạng trong list đóng băng trước khi sắp lại
  prev_rank?: number;
  boost?: number;
  // lý do kiểu Steam, backend suy ra sau khi có list (web/backend/main.py: explain); không có = không giải thích được
  reason?: RecReason;
  // "trúng": user thật sự review tích cực game này sau ảnh chụp 01/11/2022 (replay giai đoạn test)
  hit?: { date: string; hours: number };
}

export interface RecReason {
  kind: "played" | "tags" | "popular"; // hàng xóm EASE của game đã chơi | chung tag | hệ popularity
  games: { app_id: number; title: string; hours: number }[];
  tags: string[];
}

export interface RerankEvent {
  app_id: number;
  title: string;
  is_recommended: boolean;
  ts: string | null;
  source: string | null; // "web" (button) or the Kafka topic it came from
  via: string; // "kafka:steam.web.events" | "memory" (backend without Kafka)
}

export interface RecResult {
  mode: string; // "precomputed:h1", "fallback:popularity (no history)" / "(history-masked)", "cold-start:tags", ...
  items: RecItem[];
  user_id?: number;
  run_id?: string;
  unknown_tags?: string[];
  rerank?: { applied: boolean; moved: number; removed: number[]; events: RerankEvent[]; lambda: number };
}

// Một dòng của demo.games (catalog mở rộng, đủ tags, không cắt còn 5)
export interface GameDetail {
  app_id: number;
  title: string;
  rating: string;
  positive_ratio: number;
  price_final: number;
  tags: string[];
  indexed?: boolean;
}

export interface UserCheck {
  user_id: number;
  known: boolean; // có top-K precomputed hay không
}

// Lịch sử review của user trước ảnh chụp 01/11/2022 (GET /api/users/{id}/history)
export interface HistoryItem {
  app_id: number;
  title: string;
  tags: string[];
  indexed: boolean;
  hours: number;
  date: string; // YYYY-MM-DD
  is_recommended: boolean;
  rating?: string;
  price_final?: number;
  positive_ratio?: number;
}

export interface HistoryResult {
  user_id: number;
  known: boolean;
  stats: { games: number; hours: number; positive: number; first: string; last: string } | null;
  items: HistoryItem[];
}

// Hàng "Because you played X" (GET /api/because/{id})
export interface BecauseRow {
  kind: "most_played" | "recent_positive";
  anchor: { app_id: number; title: string; hours: number; date: string; indexed: boolean };
  items: RecItem[]; // source: "ease" (hàng xóm EASE) hoặc "cb-tags" (bù theo tag)
}

export interface BecauseResult {
  user_id: number;
  rows: BecauseRow[];
}
