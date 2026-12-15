import { Clock, Flame, Gamepad2, Star, Tags } from "lucide-react";
import Link from "next/link";
import { formatPrice } from "@/lib/format";
import type { RecItem, RecReason } from "@/lib/types";
import { GameImage } from "./GameImage";
import { HitPixels } from "./HitPixels";
import { Rating } from "./Rating";

const btn = "rounded-[3px] bg-surface-2 px-4 py-2 text-[13px] text-text hover:bg-accent";

// Khung lý do kiểu Steam: thanh màu bên trái + icon nét mảnh, game đã chơi hiện dạng chip (tên + giờ chơi)
function Reason({ reason }: { reason: RecReason }) {
  const box =
    "mt-4 flex flex-wrap items-center gap-x-2 gap-y-1.5 rounded-[2px] border-l-2 border-[#66c0f4] bg-[#1a3a5c]/50 px-3 py-2 text-[13px] text-[#c7d5e0]";
  const label = "flex items-center gap-1.5 text-[12px] uppercase tracking-wide text-[#66c0f4]";
  if (reason.kind === "popular") {
    return (
      <div className={box} data-testid="reason">
        <span className={label}>
          <Flame size={14} aria-hidden /> Trending
        </span>
        <span>Popular with players right now</span>
      </div>
    );
  }
  const chips = reason.games.map((g) => (
    <Link
      key={g.app_id}
      href={`/game/${g.app_id}`}
      className="flex items-center gap-1.5 rounded-[2px] bg-[#2a475e] px-2 py-0.5 text-[12px] font-semibold text-[#beee11] hover:bg-[#3d6c8d]"
    >
      <span className="max-w-[220px] truncate">{g.title}</span>
      <span className="flex items-center gap-1 text-[11px] text-[#8f98a0]">
        <Clock size={11} aria-hidden />
        {g.hours.toLocaleString("en-US")} hrs
      </span>
    </Link>
  ));
  if (reason.kind === "played") {
    return (
      <div className={box} data-testid="reason">
        <span className={label}>
          <Gamepad2 size={14} aria-hidden /> Because you played
        </span>
        {chips}
      </div>
    );
  }
  return (
    <div className={box} data-testid="reason">
      <span className={label}>
        <Tags size={14} aria-hidden /> Similar to
      </span>
      {chips}
      <span className="text-[12px] text-[#8f98a0]">{reason.tags.join(" · ")}</span>
    </div>
  );
}

// Một thẻ game trong Discovery Feed (theo discover.png)
export function DiscoverCard({ item, sourceLabel }: { item: RecItem; sourceLabel: string }) {
  const price = formatPrice(item.price_final);
  const href = `/game/${item.app_id}`;

  const hit = item.hit;

  return (
    <article
      className={`relative grid gap-5 rounded-[4px] bg-bg-deep p-4 shadow-[0_8px_24px_rgba(0,0,0,0.35)] md:grid-cols-[minmax(0,460px)_1fr] ${
        hit ? "ring-1 ring-[#f2c94c]/45" : ""
      }`}
      data-hit={hit ? "true" : undefined}
    >
      {/* Thẻ "trúng": ánh vàng nhẹ loang từ góc trên trái (chỉ một phần thẻ) + ngôi sao vàng ở đầu thẻ */}
      {hit && (
        <>
          <div
            aria-hidden
            className="pointer-events-none absolute inset-0 rounded-[4px] bg-[radial-gradient(ellipse_at_top_left,rgba(242,201,76,0.6),rgba(242,201,76,0.32)_24%,rgba(242,201,76,0.12)_40%,transparent_55%)]"
          />
          <HitPixels seed={item.app_id} />
          {/* Ruy băng chéo 45° vắt qua góc trên trái: khung cắt nhô ra ngoài thẻ 6px, hai ô tối ở mép trên / mép trái
              là phần băng gấp ra sau thẻ, dải vàng xoay -45° nằm đè lên */}
          <div
            className="absolute -left-1.5 -top-1.5 z-10 h-[90px] w-[90px] overflow-hidden"
            title={`Played after the 2022-11-01 snapshot: reviewed positively on ${hit.date} · ${hit.hours.toLocaleString("en-US")} hrs`}
          >
            <span aria-hidden className="absolute right-0 top-0 h-1.5 w-1.5 bg-[#8a6512]" />
            <span aria-hidden className="absolute bottom-0 left-0 h-1.5 w-1.5 bg-[#8a6512]" />
            <div className="absolute -right-[15px] top-[19px] flex w-[140px] -rotate-45 items-center justify-center border-y border-white/30 bg-gradient-to-b from-[#f7d774] via-[#e2b23a] to-[#c9971c] py-1.5 shadow-[0_4px_8px_rgba(0,0,0,0.5)]">
              <Star size={18} strokeWidth={1.5} className="fill-white text-white drop-shadow-[0_1px_2px_rgba(120,80,0,0.6)]" aria-label="Correct recommendation" />
            </div>
          </div>
        </>
      )}
      <Link href={href} className="relative block overflow-hidden rounded-[3px]">
        <GameImage
          appId={item.app_id}
          title={item.title}
          className="aspect-[460/215] w-full transition-transform duration-300 hover:scale-[1.03]"
        />
      </Link>

      <div className="relative flex min-w-0 flex-col">
        <div className="flex items-start justify-between gap-4">
          <div className="min-w-0">
            <Link href={href} className="block truncate text-xl font-semibold text-text hover:text-link">
              {item.title}
            </Link>
            <p className="mt-0.5 text-[13px] text-muted">
              Recommended by <span className="text-text">{sourceLabel}</span>
            </p>
            {item.indexed === false && (
              <span
                className="mt-1 inline-block rounded-[2px] bg-[#1a3a5c] px-2 py-0.5 text-[11px] text-[#66c0f4]"
                title="Released recently: not in the collaborative-filtering index yet"
              >
                New release · outside the CF index
              </span>
            )}
          </div>
          <div className="shrink-0 text-right">
            <div className="text-2xl font-semibold text-muted">#{item.rank}</div>
            {item.prev_rank !== undefined && item.prev_rank !== item.rank && (
              <div
                className={`font-mono text-[11px] ${item.prev_rank > item.rank ? "text-positive" : "text-[#c35c5c]"}`}
                title="Position in the precomputed list before re-ranking"
              >
                {item.prev_rank > item.rank ? "▲" : "▼"} from #{item.prev_rank}
              </div>
            )}
            {item.score !== null && (
              <div className="font-mono text-[11px] text-muted">score {item.score.toFixed(4)}</div>
            )}
          </div>
        </div>

        {item.tags.length > 0 && (
          <div className="mt-3 flex flex-wrap gap-1">
            {item.tags.map((t) => (
              <span key={t} className="rounded-[2px] bg-surface-2 px-2 py-0.5 text-[11px] text-muted">
                {t}
              </span>
            ))}
          </div>
        )}

        <Rating rating={item.rating} positive={item.positive_ratio} className="mt-4 max-w-[260px]" />

        {item.reason && <Reason reason={item.reason} />}

        <div className="mt-auto flex flex-wrap items-center gap-3 pt-5">
          <Link href={`${href}#similar`} className={btn}>
            Find more like this
          </Link>
          <div className="ml-auto flex items-center gap-3">
            {price && <span className="text-[15px] font-semibold text-text">{price}</span>}
            <Link href={href} className={btn}>
              Visit Store Page
            </Link>
          </div>
        </div>
      </div>
    </article>
  );
}
