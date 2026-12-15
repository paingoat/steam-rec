"use client";

import { useEffect, useRef } from "react";

const CELL = 9; // bước lưới (px), ô vuông = CELL - GAP
const GAP = 1;
// Dải "vỡ thành ô vuông" theo khoảng cách chuẩn hoá từ góc ngôi sao (0) tới góc đối diện (1), khớp với
// radial-gradient(ellipse at top left) của DiscoverCard: phần mịn tắt dần quanh 0.3-0.5, ô vuông nối tiếp ra ngoài.
const BAND_START = 0.22;
const BAND_END = 0.78;
const DENSITY = 0.45; // tỉ lệ ô được giữ ở đầu dải (giảm dần ra ngoài)
const ALPHA_START = 0.16; // chỉ là nền: nhạt hơn gradient
const LEVELS = 4; // lượng tử hoá độ đậm cho cảm giác pixel/voxel
const FPS = 15; // lấp lánh chậm, không cần 60 fps

type Cell = { x: number; y: number; a: number; phase: number; speed: number };

// Hash có seed theo ô (x, y, k): bố cục cố định cho từng game
function hash(x: number, y: number, seed: number, k = 0): number {
  let h = Math.imul(x, 374761393) ^ Math.imul(y, 668265263) ^ Math.imul(seed, 2246822519) ^ Math.imul(k, 3266489917);
  h = Math.imul(h ^ (h >>> 13), 1274126177);
  return ((h ^ (h >>> 16)) >>> 0) / 4294967296;
}

function layout(w: number, h: number, seed: number): Cell[] {
  const cells: Cell[] = [];
  for (let gy = 0; gy * CELL < h; gy++) {
    for (let gx = 0; gx * CELL < w; gx++) {
      const d = Math.hypot((gx * CELL + CELL / 2) / w, (gy * CELL + CELL / 2) / h) / Math.SQRT2;
      if (d < BAND_START || d > BAND_END) continue;
      const t = (d - BAND_START) / (BAND_END - BAND_START); // 0 -> 1 ra phía ngoài
      if (hash(gx, gy, seed) > DENSITY * Math.pow(1 - t, 2)) continue; // ít ô, càng ra ngoài càng thưa
      const a = (ALPHA_START * Math.ceil((1 - t) * LEVELS)) / LEVELS;
      cells.push({ x: gx * CELL, y: gy * CELL, a, phase: hash(gx, gy, seed, 1) * Math.PI * 2,
                   speed: 0.6 + hash(gx, gy, seed, 2) * 1.2 });
    }
  }
  return cells;
}

// Mép ánh vàng của thẻ "trúng" vỡ thành lưới ô vuông nhạt (voxel), mỗi ô lấp lánh nhẹ theo nhịp riêng
export function HitPixels({ seed }: { seed: number }) {
  const ref = useRef<HTMLCanvasElement>(null);

  useEffect(() => {
    const canvas = ref.current;
    const ctx = canvas?.getContext("2d");
    if (!canvas || !ctx) return;
    const still = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
    let cells: Cell[] = [];
    let w = 0;
    let h = 0;
    let visible = true;
    let raf = 0;
    let last = 0;

    const paint = (now: number) => {
      ctx.clearRect(0, 0, w, h);
      const s = now / 1000;
      for (const c of cells) {
        // lấp lánh: độ đậm dao động 35%-100% quanh mức nền của ô
        const k = still ? 0.8 : 0.675 + 0.325 * Math.sin(s * c.speed + c.phase);
        ctx.fillStyle = `rgba(242, 201, 76, ${(c.a * k).toFixed(3)})`;
        ctx.fillRect(c.x, c.y, CELL - GAP, CELL - GAP);
      }
    };
    const resize = () => {
      const r = canvas.getBoundingClientRect();
      if (!r.width || !r.height) return;
      w = r.width;
      h = r.height;
      const dpr = window.devicePixelRatio || 1;
      canvas.width = Math.round(w * dpr);
      canvas.height = Math.round(h * dpr);
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
      cells = layout(w, h, seed);
      paint(performance.now());
    };
    const loop = (now: number) => {
      raf = requestAnimationFrame(loop);
      if (!visible || now - last < 1000 / FPS) return;
      last = now;
      paint(now);
    };

    resize();
    const ro = new ResizeObserver(resize);
    ro.observe(canvas);
    // chỉ chạy animation khi thẻ đang trong màn hình
    const io = new IntersectionObserver(([e]) => (visible = e.isIntersecting));
    io.observe(canvas);
    if (!still) raf = requestAnimationFrame(loop);
    return () => {
      cancelAnimationFrame(raf);
      ro.disconnect();
      io.disconnect();
    };
  }, [seed]);

  return <canvas ref={ref} aria-hidden className="pointer-events-none absolute inset-0 h-full w-full rounded-[4px]" />;
}
