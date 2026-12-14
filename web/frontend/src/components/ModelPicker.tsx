"use client";

import { useRouter } from "next/navigation";
import { useTransition } from "react";
import type { ModelInfo, ModelsResponse } from "@/lib/types";

const GROUP_LABEL: Record<string, string> = {
  hybrid: "Hybrid",
  collaborative: "Collaborative filtering",
  content: "Content-based (new games)",
  popularity: "Popularity",
  legacy: "Legacy Spark baselines",
};

const fmt = (v: number | null | undefined) => (v === null || v === undefined ? "—" : v.toFixed(4));

// Chọn model từ manifest (GET /api/models), chia nhóm; đổi model = đổi ?model= (server component tải lại list)
export function ModelPicker({ models, current }: { models: ModelsResponse; current: string }) {
  const router = useRouter();
  const [pending, start] = useTransition();
  const info: ModelInfo | undefined = models.models.find((m) => m.name === current);
  const groups = models.groups.filter((g) => models.models.some((m) => m.group === g));

  return (
    <div className="flex w-full flex-col gap-x-4 gap-y-2 rounded-[3px] bg-surface px-3 py-2 md:flex-row md:items-center">
      <label className="flex shrink-0 items-center gap-2 text-[13px] text-muted md:w-[340px]">
        <span className="shrink-0">Model</span>
        <select
          aria-label="Recommendation model"
          value={current}
          disabled={pending}
          onChange={(e) => start(() => router.push(`/discover?model=${encodeURIComponent(e.target.value)}`))}
          className="w-full rounded-[3px] border border-border bg-bg-deep px-3 py-2 text-[13px] text-text focus:outline-none focus:ring-1 focus:ring-accent disabled:opacity-60"
        >
          {groups.map((g) => (
            <optgroup key={g} label={GROUP_LABEL[g] ?? g}>
              {models.models
                .filter((m) => m.group === g)
                .map((m) => (
                  <option key={m.name} value={m.name}>
                    {m.label}
                    {m.default ? " (default)" : ""}
                  </option>
                ))}
            </optgroup>
          ))}
        </select>
      </label>
      {info && (
        <div className="min-w-0 flex-1 text-[12px] leading-relaxed text-muted md:border-l md:border-border md:pl-4" data-testid="model-info">
          <p className="text-text">
            {info.description}
            {info.group === "legacy" && (
              <span className="ml-1 text-[#f2c94c]">Legacy baseline: games of the CF index only, never new releases.</span>
            )}
          </p>
          <p className="font-mono">
            ndcg@20 full {fmt(info.offline_test_B?.full)} · cold {fmt(info.offline_test_B?.cold)} · Kafka hit-rate{" "}
            {fmt(info.hit_rate)}
            {pending && <span className="ml-2 text-link">loading…</span>}
          </p>
        </div>
      )}
    </div>
  );
}
