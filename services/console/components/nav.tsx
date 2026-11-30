"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";
import { cn } from "@/lib/utils";

const LINKS = [
  { href: "/", label: "Incidents", match: (p: string) => p === "/" || p.startsWith("/incidents") },
  { href: "/benchmarks", label: "Benchmarks", match: (p: string) => p.startsWith("/benchmarks") },
];

export function Nav() {
  const path = usePathname();
  return (
    <nav className="flex items-center gap-1 text-sm">
      {LINKS.map((l) => (
        <Link
          key={l.href}
          href={l.href}
          aria-current={l.match(path) ? "page" : undefined}
          className={cn(
            "rounded px-2.5 py-1 transition-colors duration-150",
            l.match(path) ? "text-zinc-100" : "text-muted hover:text-zinc-200",
          )}
        >
          {l.label}
        </Link>
      ))}
    </nav>
  );
}
