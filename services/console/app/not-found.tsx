import Link from "next/link";

export default function NotFound() {
  return (
    <div className="py-20 text-center">
      <h1 className="text-lg font-semibold">Not found</h1>
      <p className="mt-2 text-sm text-muted">
        That incident doesn&apos;t exist.{" "}
        <Link href="/" className="text-zinc-200 underline underline-offset-4">
          Back to incidents
        </Link>
      </p>
    </div>
  );
}
