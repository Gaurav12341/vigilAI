import type { Metadata } from "next";
import type { ReactNode } from "react";
import { Nav } from "@/components/nav";
import "./globals.css";

export const metadata: Metadata = {
  title: { default: "Vigil", template: "%s · Vigil" },
  description: "Vigil on-call console: incidents, agent investigations and approvals",
};

export default function RootLayout({ children }: { children: ReactNode }) {
  return (
    <html lang="en" className="dark">
      <body className="min-h-screen bg-surface font-sans text-zinc-100 antialiased">
        <header className="sticky top-0 z-10 border-b border-line bg-surface/90 backdrop-blur">
          <div className="mx-auto flex h-12 max-w-6xl items-center gap-6 px-5">
            <span className="flex items-center gap-2 text-sm font-semibold tracking-tight">
              <span className="size-2 rounded-sm bg-zinc-100" aria-hidden />
              Vigil
            </span>
            <Nav />
          </div>
        </header>
        <main className="mx-auto max-w-6xl px-5 py-8">{children}</main>
      </body>
    </html>
  );
}
