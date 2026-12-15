"use client";

import Link from "next/link";
import { useState } from "react";
import { formatPrice } from "@/lib/format";
import type { BecauseRow } from "@/lib/types";
import { GameImage } from "./GameImage";

const PER_PAGE = 4;

function subtitle(row: BecauseRow): string {
  return row.kind === "most_played"
    ? `Your most played game · ${row.anchor.hours.toLocaleString("en-US")} hrs on record`
    : `Your latest positive review · ${row.anchor.date}`;
}

// Hàng "More Like X" kiểu Steam (trước là "Because You Played X"; đổi để khác dòng lý do trên thẻ top-20):
// 4 thẻ một trang, mũi tên hai bên, chấm trang ở dưới
export function BecauseCarousel({ row }: { row: BecauseRow }) {
  const pages = Math.max(1, Math.ceil(row.items.length / PER_PAGE));
  const [page, setPage] = useState(0);
  const shown = row.items.slice(page * PER_PAGE, page * PER_PAGE + PER_PAGE);
  const go = (d: number) => setPage((p) => (p + d + pages) % pages);
  const arrow =
    "hidden shrink-0 items-center justify-center self-center px-1 text-[56px] leading-none text-white/40 hover:text-white disabled:opacity-20 md:flex";

  return (
    <section className="rounded-[4px] bg-gradient-to-b from-[#1e3a56]/60 to-transparent px-2 pb-4 pt-5" data-testid="because-row">
      <div className="px-12">
        <h2 className="text-[22px] font-semibold text-white">
          More Like{" "}
          <Link href={`/game/${row.anchor.app_id}`} className="text-[#beee11] hover:text-link">
            {row.anchor.title}
          </Link>
        </h2>
        <p className="mt-0.5 text-[12px] text-muted">{subtitle(row)}</p>
      </div>

      <div className="mt-4 flex items-stretch gap-1">
        <button type="button" aria-label="Previous" onClick={() => go(-1)} disabled={pages < 2} className={arrow}>
          ‹
        </button>
        <div className="grid flex-1 grid-cols-2 gap-3 lg:grid-cols-4">
          {shown.map((it) => {
            const price = formatPrice(it.price_final);
            return (
              <Link
                key={it.app_id}
                href={`/game/${it.app_id}`}
                title={it.source === "cb-tags" ? `${it.title} (similar tags)` : it.title}
                className="group flex flex-col overflow-hidden rounded-[3px] bg-[#16202d] shadow-[0_8px_18px_rgba(0,0,0,0.45)] transition-transform hover:-translate-y-0.5"
              >
                <GameImage appId={it.app_id} title={it.title} variant="capsule" className="aspect-[616/353] w-full" />
                <div className="flex flex-1 flex-wrap content-start gap-1.5 bg-[#2a475e] p-2.5">
                  {it.tags.slice(0, 5).map((t) => (
                    <span key={t} className="rounded-[2px] bg-[#3d6c8d]/70 px-2 py-1 text-[12px] text-[#c7d5e0]">
                      {t}
                    </span>
                  ))}
                </div>
                <div className="flex items-center justify-between bg-[#1b2838] px-2.5 py-1.5 text-[12px]">
                  <span className="truncate text-muted group-hover:text-link">{it.title}</span>
                  {it.indexed === false && (
                    <span className="ml-2 shrink-0 rounded-[2px] bg-[#1a3a5c] px-1.5 text-[10px] text-[#66c0f4]">New</span>
                  )}
                  {price && <span className="ml-2 shrink-0 font-semibold text-[#beee11]">{price}</span>}
                </div>
              </Link>
            );
          })}
        </div>
        <button type="button" aria-label="Next" onClick={() => go(1)} disabled={pages < 2} className={arrow}>
          ›
        </button>
      </div>

      {pages > 1 && (
        <div className="mt-3 flex justify-center gap-1.5">
          {Array.from({ length: pages }, (_, i) => (
            <button
              key={i}
              type="button"
              aria-label={`Page ${i + 1}`}
              onClick={() => setPage(i)}
              className={`h-[9px] w-[15px] rounded-[2px] ${i === page ? "bg-[#c7d5e0]" : "bg-[#c7d5e0]/25 hover:bg-[#c7d5e0]/50"}`}
            />
          ))}
        </div>
      )}
    </section>
  );
}
