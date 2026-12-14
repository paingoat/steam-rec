import type { Metadata } from "next";
import Link from "next/link";
import { redirect } from "next/navigation";
import { DiscoverCard } from "@/components/DiscoverCard";
import { ModelPicker } from "@/components/ModelPicker";
import { resetActivity } from "@/app/actions";
import { BecauseCarousel } from "@/components/BecauseCarousel";
import { getBecause, getModels, getRecommendations, parseModel, sourceLabel, USING_MOCK } from "@/lib/api";
import { getUserId } from "@/lib/session";

export const metadata: Metadata = { title: "Discovery Feed" };

// Tính năng [1]: top-K game precomputed cho user đang đăng nhập
export default async function DiscoverPage({ searchParams }: PageProps<"/discover">) {
  const userId = await getUserId();
  if (userId === null) redirect("/login");

  const models = await getModels();
  const model = parseModel((await searchParams).model, models);
  const [res, because] = await Promise.all([getRecommendations(userId, model), getBecause(userId)]);
  const fallback = res.mode.startsWith("fallback");

  return (
    <div className="w-full px-6 py-10 lg:px-10">
      <div className="flex flex-wrap items-end justify-between gap-4">
        <div>
          <h1 className="text-2xl font-semibold">
            <span className="font-mono">{userId}</span>&apos;s Discovery Feed
          </h1>
          <p className="mt-1 text-[13px] text-muted">
            Recommendations just for you, based on the games you have reviewed (top-20 precomputed on 2022-11-01).
          </p>
        </div>

        {/* Chọn model (danh sách từ manifest); user fallback chỉ có popularity nên ẩn */}
        {!fallback && <ModelPicker models={models} current={model} />}
      </div>

      <div className="mt-4 flex flex-wrap items-center gap-2 text-[12px]">
        <span className="rounded-[2px] bg-surface px-2 py-1 font-mono text-muted">mode: {res.mode}</span>
        {res.run_id && <span className="rounded-[2px] bg-surface px-2 py-1 font-mono text-muted">run: {res.run_id}</span>}
        {USING_MOCK && (
          <span className="rounded-[2px] bg-[#5c4a1a] px-2 py-1 text-[#f2c94c]">Mock data — backend not connected</span>
        )}
      </div>

      {res.rerank?.applied && (
        <div className="mt-4 flex flex-wrap items-center justify-between gap-3 rounded-[3px] border border-[#1a3a5c] bg-[#10273d] px-4 py-3 text-[13px]">
          <div>
            <span className="font-semibold text-[#66c0f4]">Updated from your latest activity: </span>
            {res.rerank.events.map((e, i) => (
              <span key={`${e.app_id}-${i}`} className="text-text">
                {i > 0 && ", "}
                {e.is_recommended ? "played " : "disliked "}
                <Link href={`/game/${e.app_id}`} className="text-link hover:underline">
                  {e.title}
                </Link>
              </span>
            ))}
            <span className="text-muted">
              {" "}
              · {res.rerank.moved} games re-ranked by tag similarity
              {res.rerank.removed.length > 0 && ` · ${res.rerank.removed.length} played game removed`}
              {" "}(rule-based, on top of the precomputed list; via {res.rerank.events[0]?.via ?? "?"})
            </span>
          </div>
          <form action={resetActivity.bind(null, model)}>
            <button type="submit" className="rounded-[3px] bg-surface-2 px-3 py-1.5 text-[12px] hover:bg-accent">
              Reset activity
            </button>
          </form>
        </div>
      )}

      {fallback && (
        <p className="mt-4 rounded-[3px] border border-border bg-surface px-4 py-3 text-[13px] text-muted">
          We don&apos;t have a review history for this account yet, so here are the most popular games instead. Try{" "}
          <Link href="/browse" className="text-link hover:underline">
            Browse by Tags
          </Link>{" "}
          to get recommendations from the genres you like.
        </p>
      )}

      <div className="mt-8 flex flex-col gap-8">
        {res.items.map((item) => (
          <DiscoverCard key={item.app_id} item={item} sourceLabel={sourceLabel(item.source, models.models)} />
        ))}
      </div>

      {/* "Because You Played X": hàng xóm EASE của game chơi nhiều nhất / review tích cực gần nhất */}
      {because.rows.length > 0 && (
        <div className="mt-12 flex flex-col gap-8">
          {because.rows.map((row) => (
            <BecauseCarousel key={row.kind} row={row} />
          ))}
        </div>
      )}
    </div>
  );
}
