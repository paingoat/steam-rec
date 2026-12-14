"use client";

import { ChevronDown, CircleUserRound } from "lucide-react";
import Link from "next/link";
import { useEffect, useRef, useState } from "react";
import { logout } from "@/app/actions";

// Menu tài khoản kiểu Steam ở góc trên bên phải: tên tài khoản ▾ -> lịch sử chơi, gợi ý, đăng xuất
export function AccountMenu({ userId }: { userId: number }) {
  const [open, setOpen] = useState(false);
  const ref = useRef<HTMLDivElement>(null);

  useEffect(() => {
    const close = (e: MouseEvent) => {
      if (ref.current && !ref.current.contains(e.target as Node)) setOpen(false);
    };
    const esc = (e: KeyboardEvent) => e.key === "Escape" && setOpen(false);
    document.addEventListener("mousedown", close);
    document.addEventListener("keydown", esc);
    return () => {
      document.removeEventListener("mousedown", close);
      document.removeEventListener("keydown", esc);
    };
  }, []);

  const item = "block w-full px-4 py-2 text-left text-[13px] text-[#dcdedf] hover:bg-[#dcdedf] hover:text-[#171a21]";
  return (
    <div ref={ref} className="relative">
      <button
        type="button"
        aria-haspopup="menu"
        aria-expanded={open}
        onClick={() => setOpen((o) => !o)}
        className="flex items-center gap-2 rounded bg-surface px-3 py-1 text-sm text-muted hover:text-text"
      >
        <CircleUserRound aria-hidden className="h-5 w-5 text-link" strokeWidth={1.75} />
        user_id <span className="font-mono text-text">{userId}</span>
        <ChevronDown aria-hidden className={`h-3.5 w-3.5 transition-transform ${open ? "rotate-180" : ""}`} />
      </button>
      {open && (
        <div role="menu" className="absolute right-0 z-30 mt-1 w-56 overflow-hidden rounded-[2px] bg-[#3d4450] py-1 shadow-[0_6px_18px_rgba(0,0,0,0.5)]">
          <Link role="menuitem" href="/history" onClick={() => setOpen(false)} className={item}>
            View play history
          </Link>
          <Link role="menuitem" href="/history?sort=hours" onClick={() => setOpen(false)} className={item}>
            Most played games
          </Link>
          <Link role="menuitem" href="/discover" onClick={() => setOpen(false)} className={item}>
            Recommended for you
          </Link>
          <div className="my-1 border-t border-white/10" />
          <form action={logout}>
            <button role="menuitem" type="submit" className={item}>
              Sign out of account…
            </button>
          </form>
        </div>
      )}
    </div>
  );
}
