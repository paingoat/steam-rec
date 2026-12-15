import { Clock, ThumbsDown, ThumbsUp } from "lucide-react";
import Link from "next/link";
import type { HistoryItem } from "@/lib/types";
import { GameImage } from "./GameImage";

const SHOWN = 8;

// Dải "Recent Activity" như hồ sơ Steam: game user review gần nhất trước 01/11/2022 (đầu vào của model)
export function RecentActivity({ items, total }: { items: HistoryItem[]; total: number }) {
  if (items.length === 0) return null;
  return (
    <section className="mt-6 rounded-[4px] bg-bg-deep p-4" data-testid="recent-activity">
      <div className="flex items-baseline justify-between gap-4">
        <h2 className="text-[15px] font-semibold text-white">
          Recent Activity <span className="text-[12px] font-normal text-muted">· what the recommendations are based on</span>
        </h2>
        <Link href="/history" className="shrink-0 text-[12px] text-link hover:underline">
          View all {total} games →
        </Link>
      </div>
      <div className="mt-3 grid grid-cols-2 gap-3 sm:grid-cols-4 xl:grid-cols-8">
        {items.slice(0, SHOWN).map((it) => (
          <Link key={it.app_id} href={`/game/${it.app_id}`} title={it.title} className="group block min-w-0">
            <GameImage
              appId={it.app_id}
              title={it.title}
              className={`aspect-[460/215] w-full rounded-[2px] ${it.is_recommended ? "" : "opacity-50 grayscale"}`}
            />
            <div className="mt-1 truncate text-[12px] text-text group-hover:text-link">{it.title}</div>
            <div className="flex items-center gap-1.5 text-[11px] text-muted">
              <Clock size={12} aria-hidden />
              <span>{it.hours.toLocaleString("en-US")} hrs</span>
              {it.is_recommended ? (
                <ThumbsUp size={12} className="ml-auto text-[#66c0f4]" aria-label="Recommended" />
              ) : (
                <ThumbsDown size={12} className="ml-auto text-[#c35c5c]" aria-label="Not recommended" />
              )}
            </div>
          </Link>
        ))}
      </div>
    </section>
  );
}
