import { ThumbsDown, ThumbsUp } from "lucide-react";
import type { Metadata } from "next";
import Link from "next/link";
import { redirect } from "next/navigation";
import { GameImage } from "@/components/GameImage";
import { getHistory, USING_MOCK } from "@/lib/api";
import { getUserId } from "@/lib/session";

export const metadata: Metadata = { title: "Play history" };

const SORTS = [
  { key: "recent", label: "Recently reviewed" },
  { key: "hours", label: "Most played" },
] as const;

// Lịch sử chơi của user (review trước ảnh chụp 01/11/2022), giống trang "Games" trong hồ sơ Steam
export default async function HistoryPage({ searchParams }: PageProps<"/history">) {
  const userId = await getUserId();
  if (userId === null) redirect("/login");
  const sort = (await searchParams).sort === "hours" ? "hours" : "recent";
  const h = await getHistory(userId, sort);
  const maxHours = Math.max(1, ...h.items.map((i) => i.hours));

  return (
    <div className="w-full px-6 py-10 lg:px-10">
      <h1 className="text-2xl font-semibold">
        <span className="font-mono">{userId}</span>&apos;s play history
      </h1>
      <p className="mt-1 text-[13px] text-muted">
        Games this account reviewed before 2022-11-01 (the snapshot the recommendations were computed on), with the
        playtime recorded at review time.
        {USING_MOCK && <span className="ml-2 text-[#f2c94c]">Mock data — backend not connected</span>}
      </p>

      {h.stats ? (
        <div className="mt-6 grid gap-4 sm:grid-cols-2 xl:grid-cols-4">
          {[
            { label: "Games reviewed", value: h.stats.games.toLocaleString("en-US") },
            { label: "Hours on record", value: h.stats.hours.toLocaleString("en-US") },
            { label: "Recommended", value: `${h.stats.positive} / ${h.stats.games}` },
            { label: "Reviews between", value: `${h.stats.first} → ${h.stats.last}` },
          ].map((s) => (
            <div key={s.label} className="rounded-[4px] bg-bg-deep p-4">
              <div className="text-[12px] text-muted">{s.label}</div>
              <div className="mt-1 text-xl font-semibold">{s.value}</div>
            </div>
          ))}
        </div>
      ) : (
        <p className="mt-6 rounded-[3px] border border-border bg-surface px-4 py-3 text-[13px] text-muted">
          No review history for this account in the dataset{h.known ? "" : " (it is not one of the 100k demo users)"}.
          Recommendations fall back to popular games;{" "}
          <Link href="/browse" className="text-link hover:underline">
            Browse by Tags
          </Link>{" "}
          to start from genres you like.
        </p>
      )}

      {h.items.length > 0 && (
        <>
          <div className="mt-8 flex gap-1 rounded-[3px] bg-surface p-1 text-[13px] sm:w-fit">
            {SORTS.map((s) => (
              <Link
                key={s.key}
                href={`/history?sort=${s.key}`}
                className={`rounded-[2px] px-3 py-1.5 ${s.key === sort ? "bg-accent text-white" : "text-muted hover:text-text"}`}
              >
                {s.label}
              </Link>
            ))}
          </div>

          <ul className="mt-4 flex flex-col gap-2" data-testid="history-list">
            {h.items.map((it) => (
              <li key={it.app_id} className="flex items-center gap-4 rounded-[4px] bg-bg-deep p-3 hover:bg-surface">
                <Link href={`/game/${it.app_id}`} className="shrink-0 overflow-hidden rounded-[2px]">
                  <GameImage appId={it.app_id} title={it.title} className="aspect-[460/215] w-[184px]" />
                </Link>
                <div className="min-w-0 flex-1">
                  <Link href={`/game/${it.app_id}`} className="block truncate text-[16px] font-semibold hover:text-link">
                    {it.title}
                  </Link>
                  <div className="mt-1 text-[12px] text-muted">{it.tags.slice(0, 4).join(" · ")}</div>
                  <div className="mt-2 h-[6px] w-full max-w-[360px] rounded-full bg-surface-2">
                    <div className="h-full rounded-full bg-link" style={{ width: `${(100 * it.hours) / maxHours}%` }} />
                  </div>
                </div>
                <div className="w-[140px] shrink-0 text-right text-[13px]">
                  <div className="font-semibold">{it.hours.toLocaleString("en-US")} hrs on record</div>
                  <div className="mt-0.5 text-[12px] text-muted">Reviewed {it.date}</div>
                </div>
                <div
                  className={`flex w-[150px] shrink-0 items-center justify-center gap-1.5 rounded-[2px] px-3 py-2 text-[12px] ${
                    it.is_recommended ? "bg-[#1a3a5c] text-[#66c0f4]" : "bg-[#3a1f1f] text-[#d9534f]"
                  }`}
                >
                  {it.is_recommended ? <ThumbsUp size={14} aria-hidden /> : <ThumbsDown size={14} aria-hidden />}
                  {it.is_recommended ? "Recommended" : "Not Recommended"}
                </div>
              </li>
            ))}
          </ul>
        </>
      )}
    </div>
  );
}
