import { cva, type VariantProps } from "class-variance-authority";
import type { HTMLAttributes } from "react";
import { cn } from "@/lib/utils";

const badgeVariants = cva(
  "inline-flex items-center gap-1.5 rounded px-1.5 py-0.5 text-xs font-medium ring-1 ring-inset",
  {
    variants: {
      tone: {
        neutral: "bg-zinc-500/10 text-zinc-300 ring-zinc-500/25",
        active: "bg-sky-500/10 text-sky-300 ring-sky-500/25",
        waiting: "bg-amber-500/10 text-amber-300 ring-amber-500/30",
        good: "bg-emerald-500/10 text-emerald-300 ring-emerald-500/25",
        bad: "bg-rose-500/10 text-rose-300 ring-rose-500/25",
        warn: "bg-orange-500/10 text-orange-300 ring-orange-500/25",
      },
    },
    defaultVariants: { tone: "neutral" },
  },
);

export type BadgeProps = HTMLAttributes<HTMLSpanElement> & VariantProps<typeof badgeVariants>;

export function Badge({ className, tone, ...props }: BadgeProps) {
  return <span className={cn(badgeVariants({ tone }), className)} {...props} />;
}
