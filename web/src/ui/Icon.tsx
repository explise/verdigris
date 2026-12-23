const paths = {
  logs: "M9 5h12M9 12h9M9 19h12M3 5h1M3 12h1M3 19h1",
  tail: "M2 12h5l3-8 4 16 3-8h5",
  dashboards: "M3 3h7v10H3zM14 3h7v6h-7zM14 13h7v8h-7zM3 17h7v4H3z",
  alerts: "M18 9a6 6 0 0 0-12 0c0 5-3 6-3 8h18c0-2-3-3-3-8M10 20q2 3 4 0",
  storage: "M4 6c0-4 16-4 16 0S4 10 4 6v12c0 4 16 4 16 0V6M4 12c0 4 16 4 16 0",
  cost: "M12 2a10 10 0 1 0 .01 0M15 8H11a2 2 0 0 0 0 4h2a2 2 0 0 1 0 4H9m3 0v2m0-12v2",
  pipelines: "M5 3a2.5 2.5 0 1 0 .01 0M19 16a2.5 2.5 0 1 0 .01 0M5 8v7a4 4 0 0 0 4 4h7M8 6h7a4 4 0 0 1 4 4v6",
  settings: "M10 3h4l.8 2.5 2 .9 2.6-.5 2 3.6-1.8 2v2l1.5 2-2 3.4-2.5-.5-2 1L14 22h-4l-.7-2.6-2-1-2.5.5-2-3.4 1.6-2v-2l-1.8-2 2-3.6 2.6.5 2-.9zM12 9a3.5 3.5 0 1 0 .01 0",
  sun: "M12 7a5 5 0 1 0 .01 0M12 2v1M2 12h1M12 21v1M21 12h1M5 5l1 1M18 18l1 1M5 19l1-1M18 6l1-1",
  moon: "M20.8 14A9 9 0 0 1 10 3.2 9 9 0 1 0 20.8 14z",
  layers: "M2 7l10-5 10 5-10 5zM2 12l10 5 10-5M2 17l10 5 10-5",
  switch: "M8 9l4-4 4 4M8 15l4 4 4-4",
  check: "M4 12l5 5L20 6", close: "M6 6l12 12M18 6 6 18",
  arrow: "M5 12h14M13 6l6 6-6 6", down: "M6 9l6 6 6-6",
  panel: "M4 4h16q1 0 1 1v14q0 1-1 1H4q-1 0-1-1V5q0-1 1-1M9 4v16",
  play: "M6 4l13 8-13 8z", terminal: "M4 6l6 6-6 6M12 18h8",
  refresh: "M20 10a8 8 0 1 0-1 6M20 4v6h-6",
  clock: "M12 3a9 9 0 1 0 .01 0M12 7v5l3 2",
  book: "M4 6a2 2 0 0 1 2-2h14v16H6a2 2 0 0 1-2-2zM4 18a2 2 0 0 1 2-2h14M9 4v12",
  search: "M10.5 3a7.5 7.5 0 1 0 .01 0M16 16l5 5",
  download: "M12 3v12M7 10l5 5 5-5M4 15v5h16v-5",
  trash: "M3 6h18M9 6V3h6v3M6 6l1 15h10l1-15M10 10v7M14 10v7",
  cloud: "M7 18h11a4 4 0 0 0 .5-8 7 7 0 0 0-13.7 1A3.6 3.6 0 0 0 7 18z",
};
export type IconName = keyof typeof paths;
export function Icon(props: { name: IconName; size?: number }) {
  return <svg aria-hidden="true" width={props.size ?? 16} height={props.size ?? 16}
    viewBox="0 0 24 24" fill={props.name === "play" ? "currentColor" : "none"}
    stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round">
    <path d={paths[props.name]} />
  </svg>;
}
