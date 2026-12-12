// Khớp với output của steam_rec.serving.demo.Demo (xem docs/web-demo.md)

// 5 hệ của v4.1 (top-20 tính sẵn, data/replay); h1 = SASRec + 0.25·EASE (weighted RRF) là hệ mặc định
export type Model = "h1" | "h1_new_hot" | "sasrec" | "ease" | "pop_recent_ext";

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
}

export interface RecResult {
  mode: string; // "precomputed:h1", "fallback:popularity (no history)" / "(history-masked)", "cold-start:tags", ...
  items: RecItem[];
  user_id?: number;
  run_id?: string;
  unknown_tags?: string[];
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
