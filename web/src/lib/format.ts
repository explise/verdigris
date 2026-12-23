/** Storage and scan sizes use binary units in the server cost model. */
export function fmtBytes(gib: number) {
  if (!gib) return "0 B";
  const power = Math.max(0, Math.min(5, Math.floor(Math.log2(gib) / 10) + 3));
  const size = gib * 1024 ** (3 - power);
  return `${size.toLocaleString(undefined, { maximumFractionDigits: 1 })} ${["B", "KiB", "MiB", "GiB", "TiB", "PiB"][power]}`;
}

export const usd = (n: number) => "$" + n.toFixed(2);

export const esc = (s: unknown) =>
  String(s).replace(/[&<>]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;" }[c] as string));
