"use client";

import { scaleLinear } from "d3-scale";
import {
  ColorType,
  createChart,
  createSeriesMarkers,
  CrosshairMode,
  LineStyle,
  type IChartApi,
  type ISeriesApi,
  type ISeriesMarkersPluginApi,
  type Logical,
  type SeriesMarker,
  type SeriesPartialOptions,
  type Time,
  type UTCTimestamp,
  type WhitespaceData,
} from "lightweight-charts";
import {
  useCallback,
  useEffect,
  useId,
  useMemo,
  useRef,
  useState,
  type KeyboardEvent,
  type PointerEvent,
} from "react";

import { fmtFixed, fmtPercent, fmtPrice, fmtQty, fmtTime } from "@/lib/format";
import type { Anomaly, Candle, Interval } from "@/lib/schemas";
import { autoRange, WIDEST_MARK } from "@/lib/chart-range";
import type { Slot } from "@/lib/series";

import { useTheme } from "../theme-toggle";

import { CandleSeries, type CandleData, type CandleOptions } from "./candle-series";

type Bar = CandleData | WhitespaceData<Time>;
type CandleSeriesApi = ISeriesApi<
  "Custom",
  Time,
  Bar,
  CandleOptions,
  SeriesPartialOptions<CandleOptions>
>;

interface Palette {
  surface: string;
  ink: string;
  ink2: string;
  hairline: string;
  axis: string;
  up: string;
  down: string;
  font: string;
}

interface VolumeBar {
  index: number;
  x: number;
  width: number;
  buyY: number;
  buyH: number;
  sellY: number;
  sellH: number;
}

interface VolumeLayout {
  plotWidth: number;
  bars: VolumeBar[];
  ticks: { value: number; y: number; label: string }[];
  /** The time axis shared by the candles and the volume, drawn by this site. */
  times: { x: number; label: string }[];
  /** Centre of the first and of the newest time slot, slot width and mark width, in px. */
  fit: { first: number; last: number; slot: number; mark: number } | null;
}

/** Steps a time axis may use, in windows of the interval (seconds for 1 s, minutes for 1 min). */
const TIME_STEPS = [1, 2, 5, 10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600];
const AXIS_HEIGHT = 24;

const VOLUME_HEIGHT = 112;
const VOLUME_TOP = 8;
const VOLUME_BOTTOM = 4;
/** Open minutes are drawn faded: they will still change. */
const OPEN_ALPHA = 0.42;

function readPalette(): Palette {
  const style = getComputedStyle(document.documentElement);
  const token = (name: string) => style.getPropertyValue(name).trim();
  return {
    surface: token("--surface"),
    ink: token("--ink"),
    ink2: token("--ink-2"),
    hairline: token("--hairline"),
    axis: token("--axis"),
    up: token("--s1"),
    down: token("--s8"),
    font: getComputedStyle(document.body).fontFamily,
  };
}

function toBar(slot: Slot): Bar {
  const time = (slot.time / 1000) as UTCTimestamp;
  const candle = slot.candle;
  if (!candle) return { time };
  return {
    time,
    open: candle.open,
    high: candle.high,
    low: candle.low,
    close: candle.close,
    final: candle.closed,
  };
}

/** Radius 4 on the free end only, square where the bar meets the baseline or the gap. */
function roundedTop(x: number, y: number, width: number, height: number): string {
  const r = Math.min(4, width / 2, height);
  return `M${x} ${y + height}V${y + r}a${r} ${r} 0 0 1 ${r} ${-r}h${width - 2 * r}a${r} ${r} 0 0 1 ${r} ${r}V${y + height}z`;
}

/**
 * The hero: candles drawn by lightweight-charts, and under them, on the same time scale,
 * the volume of each candle split by taker side (an SVG drawn by this site, positioned with
 * the coordinates lightweight-charts reports, so both scroll and zoom together).
 */
export function MarketChart({
  slots,
  interval,
  decimals,
  base,
  anomalies,
  height,
  label,
}: {
  slots: Slot[];
  interval: Interval;
  decimals: number;
  base: string;
  anomalies: Anomaly[];
  height: number;
  label: string;
}) {
  const theme = useTheme();
  const containerRef = useRef<HTMLDivElement | null>(null);
  const chartRef = useRef<IChartApi | null>(null);
  const seriesRef = useRef<CandleSeriesApi | null>(null);
  const markersRef = useRef<ISeriesMarkersPluginApi<Time> | null>(null);
  const paletteRef = useRef<Palette | null>(null);
  const slotsRef = useRef<Slot[]>(slots);
  const drawnRef = useRef<Slot[]>([]);
  const frameRef = useRef<number | null>(null);
  const followRef = useRef(true);
  // True until the reader pans or zooms: the chart then keeps the view of autoRange().
  const autoRef = useRef(true);
  const pressRef = useRef<{ x: number; pointers: number } | null>(null);
  const retryRef = useRef(0);
  const measureRef = useRef<() => void>(() => {});
  const intervalRef = useRef(interval);
  const zoomRef = useRef<{ x: number; from: number; to: number } | null>(null);
  const clipId = useId();
  const [hover, setHover] = useState<number | null>(null);
  const [volume, setVolume] = useState<VolumeLayout | null>(null);
  const [ready, setReady] = useState(false);

  // The volume bars take their x from lightweight-charts: recomputed whenever the time
  // scale moves, the chart is resized or data arrives, at most once per animation frame.
  const measure = useCallback(() => {
    if (frameRef.current !== null) return;
    frameRef.current = requestAnimationFrame(() => {
      frameRef.current = null;
      const chart = chartRef.current;
      if (!chart) return;
      const timeScale = chart.timeScale();
      const range = timeScale.getVisibleLogicalRange();
      const all = slotsRef.current;
      // The time axis of lightweight-charts is hidden (this site draws its own), so the
      // width of the plot is read from the pane.
      const plotWidth = chart.paneSize(0).width;
      if (all.length === 0) {
        if (plotWidth > 0) setVolume({ plotWidth, bars: [], ticks: [], times: [], fit: null });
        return;
      }
      if (!range || plotWidth <= 0) {
        // The chart is between two layouts (first paint, resize): keep what is drawn and
        // look again shortly.
        if (retryRef.current < 40) {
          retryRef.current += 1;
          setTimeout(() => measureRef.current(), 100);
        }
        return;
      }
      retryRef.current = 0;
      const from = Math.max(Math.floor(range.from), 0);
      const to = Math.min(Math.ceil(range.to), all.length - 1);
      let max = 0;
      for (let i = from; i <= to; i++) {
        const candle = all[i].candle;
        if (candle && candle.volume > max) max = candle.volume;
      }
      const y = scaleLinear()
        .domain([0, max > 0 ? max : 1])
        .nice(2)
        .range([VOLUME_HEIGHT - VOLUME_BOTTOM, VOLUME_TOP]);
      const baseline = y(0);
      const spacing = timeScale.options().barSpacing;
      const width = Math.max(Math.min(spacing - 2, WIDEST_MARK), 1);
      const bars: VolumeBar[] = [];
      for (let i = from; i <= to; i++) {
        const candle = all[i].candle;
        if (!candle || candle.volume <= 0) continue;
        const center = timeScale.logicalToCoordinate(i as Logical);
        if (center === null) continue;
        const total = baseline - y(candle.volume);
        const buyH = total * (candle.buy_volume / candle.volume);
        const sellH = total - buyH;
        // A 2 px surface gap separates the two segments when both are tall enough to show.
        const gap = buyH > 3 && sellH > 3 ? 2 : 0;
        bars.push({
          index: i,
          x: center - width / 2,
          width,
          buyY: baseline - buyH,
          buyH,
          sellY: baseline - total,
          sellH: Math.max(sellH - gap, 0),
        });
      }
      // Volume axis: the decimals its ticks need and no more ("200", "0.5", never "200.000").
      const tickValues = y.ticks(2).filter((value) => value > 0);
      let places = 0;
      for (const value of tickValues) {
        while (places < 8 && Math.abs(value - Number(value.toFixed(places))) > value * 1e-9) {
          places += 1;
        }
      }
      const ticks = tickValues.map((value) => ({
        value,
        y: y(value),
        label: fmtFixed(value, places),
      }));

      // Time axis: labels on round times, far enough apart to never touch, none cut by an
      // edge, and only under the time the data covers: no label over an empty future.
      const unit = intervalRef.current === "1s" ? 1000 : 60_000;
      const perMinute = intervalRef.current === "1s" ? 60 : 1;
      // A label with seconds is about 56 px wide, one without about 36 px; a narrow plot
      // (a phone) accepts labels closer together so that it still shows a few.
      const room = (n: number) => (n < perMinute ? 92 : 64) - (plotWidth < 480 ? 20 : 0);
      const step = TIME_STEPS.find((n) => n * spacing >= room(n)) ?? 3600;
      const withSeconds = intervalRef.current === "1s" && step < 60;
      const times: { x: number; label: string }[] = [];
      for (let i = from; i <= to; i++) {
        const time = all[i].time;
        if (time % (step * unit) !== 0) continue;
        const x = timeScale.logicalToCoordinate(i as Logical);
        if (x === null || x < 30 || x > plotWidth - 30) continue;
        times.push({ x, label: fmtTime(time, { seconds: withSeconds }) });
      }
      // Where the first and the newest time slot sit: what the checks of the site read.
      const fit = {
        first: timeScale.logicalToCoordinate(0 as Logical) ?? NaN,
        last: timeScale.logicalToCoordinate((all.length - 1) as Logical) ?? NaN,
        slot: spacing,
        mark: width,
      };
      setVolume({ plotWidth, bars, ticks, times, fit });
    });
  }, []);

  useEffect(() => {
    measureRef.current = measure;
  }, [measure]);

  /** Puts the chart back on the view it keeps by itself, if the reader has not taken over. */
  const applyAuto = useCallback(() => {
    const chart = chartRef.current;
    const count = slotsRef.current.length;
    const container = containerRef.current;
    if (!chart || !container || count === 0 || !autoRef.current) return;
    // Hidden (the table is shown in its place) or collapsed: there is no plot to fit. The
    // resize observer comes back here when the chart gets a width again.
    if (container.clientWidth <= 0) return;
    // Before its first layout the library reports no pane: the price scale takes 76 px.
    const plot = chart.paneSize(0).width || container.clientWidth - 76;
    if (plot <= 0) return;
    chart.timeScale().setVisibleLogicalRange(autoRange(count, plot, intervalRef.current));
  }, []);

  // Create the chart once per mount.
  useEffect(() => {
    const container = containerRef.current;
    if (!container) return;
    const palette = readPalette();
    paletteRef.current = palette;
    const chart = createChart(container, {
      autoSize: true,
      layout: {
        background: { type: ColorType.Solid, color: palette.surface },
        textColor: palette.ink2,
        fontFamily: palette.font,
        fontSize: 12,
        // Required by the licence of lightweight-charts: keep the attribution link.
        attributionLogo: true,
      },
      grid: {
        vertLines: { visible: false },
        horzLines: { color: palette.hairline, style: LineStyle.Solid },
      },
      rightPriceScale: {
        borderVisible: false,
        scaleMargins: { top: 0.14, bottom: 0.08 },
        minimumWidth: 76,
        // A label cut by the edge of the plot is not drawn at all.
        entireTextOnly: true,
      },
      timeScale: {
        // Hidden: the time axis is drawn once, under the volume, for both charts.
        visible: false,
        rightOffset: 3,
        barSpacing: 8,
        minBarSpacing: 1.5,
        // No maxBarSpacing on purpose: the library then keeps a slot to half the plot at
        // every width, which is what stops a slot from being wider than the plot when the
        // window shrinks at once (its time scale throws in that case). autoRange() stays
        // inside the same limit.
        // New candles fill the room on the right first; the data effect scrolls after that.
        shiftVisibleRangeOnNewBar: false,
      },
      crosshair: {
        mode: CrosshairMode.Magnet,
        vertLine: {
          color: palette.ink2,
          width: 1,
          style: LineStyle.Solid,
          labelVisible: false,
        },
        horzLine: {
          color: palette.ink2,
          width: 1,
          style: LineStyle.Solid,
          labelBackgroundColor: palette.ink,
        },
      },
      // The page scrolls with the wheel; the chart pans by dragging and zooms by pinching
      // or by dragging the time axis under the volume.
      handleScroll: {
        mouseWheel: false,
        pressedMouseMove: true,
        horzTouchDrag: true,
        vertTouchDrag: false,
      },
      handleScale: { mouseWheel: false, pinch: true, axisPressedMouseMove: false },
      localization: {
        timeFormatter: (time: Time) => fmtTime((time as number) * 1000) + " UTC",
      },
    });
    const series: CandleSeriesApi = chart.addCustomSeries(new CandleSeries(), {
      // Rising: hollow, series blue. Falling: filled, series red. Two cues, not colour alone.
      upColor: palette.up,
      downColor: palette.down,
      surface: palette.surface,
      fade: OPEN_ALPHA,
      maxBodyWidth: WIDEST_MARK,
      // No last value label on the price axis: it would sit on top of the axis labels. The
      // newest close is the headline figure and the readout above the chart.
      priceLineVisible: false,
      lastValueVisible: false,
    });
    chartRef.current = chart;
    seriesRef.current = series;
    markersRef.current = createSeriesMarkers(series, []);
    drawnRef.current = [];

    const onRange = () => {
      const range = chart.timeScale().getVisibleLogicalRange();
      // Follow new candles only while the newest one is in view.
      if (range) followRef.current = range.to >= slotsRef.current.length - 1.5;
      measure();
    };
    const onCrosshair = (param: { logical?: Logical; point?: { x: number; y: number } }) => {
      if (param.point === undefined || param.logical === undefined) {
        setHover(null);
        return;
      }
      const index = Math.round(param.logical);
      setHover(index >= 0 && index < slotsRef.current.length ? index : null);
    };
    chart.timeScale().subscribeVisibleLogicalRangeChange(onRange);
    chart.subscribeCrosshairMove(onCrosshair);
    // A new width: the view is fitted again, once the chart has taken its new size.
    const resize = new ResizeObserver(() => {
      requestAnimationFrame(() => {
        if (chartRef.current !== chart) return;
        applyAuto();
        measure();
      });
    });
    resize.observe(container);
    // Canvas text uses the web font only once it is loaded.
    void document.fonts.ready.then(() => {
      if (chartRef.current === chart) {
        chart.applyOptions({ layout: { fontFamily: readPalette().font } });
      }
    });
    setReady(true);
    return () => {
      resize.disconnect();
      if (frameRef.current !== null) cancelAnimationFrame(frameRef.current);
      frameRef.current = null;
      chart.remove();
      chartRef.current = null;
      seriesRef.current = null;
      markersRef.current = null;
    };
  }, [measure, applyAuto]);

  // Theme: the chart is a canvas, so the tokens are read again and applied by hand.
  useEffect(() => {
    const chart = chartRef.current;
    const series = seriesRef.current;
    if (!chart || !series || theme === null) return;
    const palette = readPalette();
    paletteRef.current = palette;
    chart.applyOptions({
      layout: {
        background: { type: ColorType.Solid, color: palette.surface },
        textColor: palette.ink2,
      },
      grid: { horzLines: { color: palette.hairline } },
      crosshair: {
        vertLine: { color: palette.ink2 },
        horzLine: { color: palette.ink2, labelBackgroundColor: palette.ink },
      },
    });
    series.applyOptions({ upColor: palette.up, downColor: palette.down, surface: palette.surface });
  }, [theme]);

  useEffect(() => {
    const series = seriesRef.current;
    if (!series) return;
    const step = decimals >= 5 ? 0.00001 : decimals === 4 ? 0.0001 : 0.01;
    series.applyOptions({
      priceFormat: {
        type: "custom",
        minMove: step,
        formatter: (price: number) => fmtFixed(price, decimals),
      },
    });
  }, [decimals, ready]);

  useEffect(() => {
    intervalRef.current = interval;
    measure();
  }, [interval, measure]);

  // Data. A candle appended at the end (the usual case, once per second) is an update;
  // anything else (a backfill, a late candle, a dropped oldest candle) redraws.
  useEffect(() => {
    const chart = chartRef.current;
    const series = seriesRef.current;
    if (!chart || !series) return;
    slotsRef.current = slots;
    const drawn = drawnRef.current;
    let appendFrom = -1;
    if (
      drawn.length > 0 &&
      slots.length >= drawn.length &&
      slots[0].time === drawn[0].time
    ) {
      appendFrom = drawn.length - 1;
      for (let i = 0; i < drawn.length - 1; i++) {
        if (slots[i].time !== drawn[i].time || slots[i].candle !== drawn[i].candle) {
          appendFrom = -1;
          break;
        }
      }
      if (appendFrom >= 0 && slots[appendFrom].time !== drawn[appendFrom].time) appendFrom = -1;
    }
    const timeScale = chart.timeScale();
    // Once the reader has panned or zoomed, the view is theirs: the zoom is kept, and the
    // view only moves to keep its distance to the newest candle while that candle is in
    // view (one slot per new candle). Otherwise the same candles stay in view.
    const following = followRef.current;
    const grown = slots.length - drawn.length;
    if (appendFrom >= 0) {
      for (let i = appendFrom; i < slots.length; i++) series.update(toBar(slots[i]));
      const range = timeScale.getVisibleLogicalRange();
      if (autoRef.current) {
        applyAuto();
      } else if (range && following && grown > 0) {
        timeScale.setVisibleLogicalRange({ from: range.from + grown, to: range.to + grown });
      }
    } else {
      const before = drawn.length > 0 ? timeScale.getVisibleLogicalRange() : null;
      series.setData(slots.map((slot) => toBar(slot)));
      if (slots.length > 0 && (autoRef.current || before === null)) {
        applyAuto();
      } else if (slots.length > 0 && before !== null) {
        // Redraw: a backfill, a late candle, a dropped oldest candle.
        let shift = grown;
        if (!following) {
          const anchor = drawn[Math.min(Math.max(Math.round(before.from), 0), drawn.length - 1)];
          const moved = slots.findIndex((slot) => slot.time >= anchor.time);
          shift = moved === -1 ? 0 : moved - drawn.indexOf(anchor);
        }
        timeScale.setVisibleLogicalRange({ from: before.from + shift, to: before.to + shift });
      }
    }
    drawnRef.current = slots;
    measure();
  }, [slots, measure, applyAuto, ready, interval]);

  // Anomaly flags of this market, drawn on the candle they were raised on.
  useEffect(() => {
    const plugin = markersRef.current;
    const palette = paletteRef.current;
    if (!plugin || !palette) return;
    const step = interval === "1s" ? 1000 : 60_000;
    const present = new Set(slots.filter((s) => s.candle).map((s) => s.time));
    const byCandle = new Map<number, Anomaly>();
    for (const anomaly of anomalies) {
      const time = Math.floor(anomaly.time / step) * step;
      const known = byCandle.get(time);
      if (present.has(time) && (!known || Math.abs(anomaly.z_score) > Math.abs(known.z_score))) {
        byCandle.set(time, anomaly);
      }
    }
    const marks = new Map<number, string>();
    for (const [time, anomaly] of byCandle) marks.set(time, "z " + fmtFixed(anomaly.z_score, 1));
    // A minute Flink has not closed yet says so on the chart itself.
    for (const slot of slots) {
      if (slot.candle && !slot.candle.closed) {
        const flag = marks.get(slot.time);
        marks.set(slot.time, flag ? flag + ", not final" : "not final");
      }
    }
    const markers: SeriesMarker<Time>[] = [...marks.entries()]
      .sort((a, b) => a[0] - b[0])
      .map(([time, text]) => ({
        time: (time / 1000) as UTCTimestamp,
        position: "aboveBar",
        shape: "circle",
        color: text === "not final" ? palette.ink2 : palette.ink,
        size: text === "not final" ? 0.5 : 0.8,
        text,
      }));
    plugin.setMarkers(markers);
  }, [anomalies, slots, interval, theme, ready]);

  const shown = hover !== null && hover < slots.length ? hover : null;
  const latest = useMemo(() => {
    for (let i = slots.length - 1; i >= 0; i--) if (slots[i].candle) return i;
    return null;
  }, [slots]);
  const readIndex = shown ?? latest;
  const read = readIndex === null ? null : slots[readIndex];

  const pointAt = useCallback((index: number | null) => {
    const chart = chartRef.current;
    const series = seriesRef.current;
    if (!chart || !series) return;
    const slot = index === null ? null : slotsRef.current[index];
    if (!slot || !slot.candle) {
      chart.clearCrosshairPosition();
      return;
    }
    chart.setCrosshairPosition(slot.candle.close, (slot.time / 1000) as UTCTimestamp, series);
  }, []);

  function onVolumeMove(event: PointerEvent<SVGSVGElement>) {
    const chart = chartRef.current;
    if (!chart) return;
    const bounds = event.currentTarget.getBoundingClientRect();
    const logical = chart.timeScale().coordinateToLogical(event.clientX - bounds.left);
    if (logical === null) return;
    const index = Math.round(logical);
    if (index < 0 || index >= slotsRef.current.length) {
      setHover(null);
      pointAt(null);
      return;
    }
    setHover(index);
    pointAt(index);
  }

  // Dragging the time axis sideways zooms, the right edge staying where it is. A double
  // click goes back to the opening view.
  function onAxisDown(event: PointerEvent<SVGSVGElement>) {
    const range = chartRef.current?.timeScale().getVisibleLogicalRange();
    if (!range) return;
    event.currentTarget.setPointerCapture(event.pointerId);
    zoomRef.current = { x: event.clientX, from: range.from, to: range.to };
  }

  // A drag across the plot pans it, two fingers zoom it: from then on the view is the
  // reader's, and new candles no longer move it unless the newest one is in view.
  function onPlotDown(event: PointerEvent<HTMLDivElement>) {
    const press = pressRef.current;
    if (press) {
      press.pointers += 1;
      autoRef.current = false;
    } else {
      pressRef.current = { x: event.clientX, pointers: 1 };
    }
  }

  function onPlotMove(event: PointerEvent<HTMLDivElement>) {
    const press = pressRef.current;
    if (press && Math.abs(event.clientX - press.x) > 4) autoRef.current = false;
  }

  function onPlotUp() {
    const press = pressRef.current;
    if (!press) return;
    press.pointers -= 1;
    if (press.pointers <= 0) pressRef.current = null;
  }

  function onAxisMove(event: PointerEvent<SVGSVGElement>) {
    const start = zoomRef.current;
    const chart = chartRef.current;
    if (!start || !chart) return;
    autoRef.current = false;
    const factor = Math.exp((start.x - event.clientX) / 160);
    const span = Math.min(Math.max((start.to - start.from) * factor, 12), slots.length + 60);
    chart.timeScale().setVisibleLogicalRange({ from: start.to - span, to: start.to });
  }

  function onAxisReset() {
    autoRef.current = true;
    followRef.current = true;
    applyAuto();
  }

  function onKeyDown(event: KeyboardEvent<HTMLDivElement>) {
    if (slots.length === 0) return;
    const current = shown ?? latest ?? slots.length - 1;
    let next: number;
    if (event.key === "ArrowLeft") next = Math.max(current - 1, 0);
    else if (event.key === "ArrowRight") next = Math.min(current + 1, slots.length - 1);
    else if (event.key === "Home") next = 0;
    else if (event.key === "End") next = slots.length - 1;
    else if (event.key === "Escape") {
      setHover(null);
      pointAt(null);
      return;
    } else return;
    event.preventDefault();
    setHover(next);
    pointAt(next);
  }

  const hoverBar = volume && shown !== null ? volume.bars.find((b) => b.index === shown) : null;
  const hoverX =
    hoverBar !== null && hoverBar !== undefined ? hoverBar.x + hoverBar.width / 2 : null;

  return (
    <div
      className="min-w-0"
      role="group"
      aria-roledescription="chart"
      aria-label={label + " Use the left and right arrow keys to read one candle at a time."}
      tabIndex={0}
      onKeyDown={onKeyDown}
      onBlur={() => {
        setHover(null);
        pointAt(null);
      }}
      data-candles={slots.filter((s) => s.candle).length}
      data-last-time={latest === null ? "" : slots[latest].time}
      data-slots={slots.length}
      data-plot-width={volume ? Math.round(volume.plotWidth) : ""}
      data-slot-first={volume?.fit ? volume.fit.first.toFixed(1) : ""}
      data-slot-last={volume?.fit ? volume.fit.last.toFixed(1) : ""}
      data-slot-width={volume?.fit ? volume.fit.slot.toFixed(2) : ""}
      data-mark-width={volume?.fit ? volume.fit.mark.toFixed(1) : ""}
    >
      <Readout
        slot={read}
        decimals={decimals}
        base={base}
        interval={interval}
        live={shown === null}
      />
      <div
        ref={containerRef}
        data-plot=""
        style={{ height }}
        className="mt-2 w-full"
        onPointerDown={onPlotDown}
        onPointerMove={onPlotMove}
        onPointerUp={onPlotUp}
        onPointerCancel={onPlotUp}
      />
      <p className="mt-3 text-caption text-ink-2">
        Volume per candle, in {base}, split by the side of the taker
      </p>
      <svg
        width="100%"
        height={VOLUME_HEIGHT}
        className="mt-1 block touch-pan-y"
        aria-hidden="true"
        focusable="false"
        onPointerMove={onVolumeMove}
        onPointerLeave={() => {
          setHover(null);
          pointAt(null);
        }}
      >
        {volume ? (
          <>
            {volume.ticks.map((tick) => (
              <g key={tick.value}>
                <line
                  x1="0"
                  x2={volume.plotWidth}
                  y1={tick.y}
                  y2={tick.y}
                  stroke="var(--hairline)"
                  strokeWidth="1"
                />
                <text
                  x={volume.plotWidth + 8}
                  y={tick.y}
                  dy="0.32em"
                  fontSize="12"
                  fill="var(--ink-2)"
                  style={{ fontVariantNumeric: "tabular-nums" }}
                >
                  {tick.label}
                </text>
              </g>
            ))}
            <clipPath id={clipId}>
              <rect x="0" y="0" width={volume.plotWidth} height={VOLUME_HEIGHT} />
            </clipPath>
            <g clipPath={`url(#${clipId})`}>
              {volume.bars.map((bar) => {
                const open = slots[bar.index]?.candle?.closed === false;
                const topIsSell = bar.sellH > 0.5;
                return (
                  <g key={bar.index} opacity={open ? OPEN_ALPHA : 1}>
                    {bar.buyH > 0.5 ? (
                      topIsSell ? (
                        <rect
                          x={bar.x}
                          y={bar.buyY}
                          width={bar.width}
                          height={bar.buyH}
                          fill="var(--s1)"
                        />
                      ) : (
                        <path
                          d={roundedTop(bar.x, bar.buyY, bar.width, bar.buyH)}
                          fill="var(--s1)"
                        />
                      )
                    ) : null}
                    {topIsSell ? (
                      <path
                        d={roundedTop(bar.x, bar.sellY, bar.width, bar.sellH)}
                        fill="var(--s8)"
                      />
                    ) : null}
                  </g>
                );
              })}
            </g>
            <line
              x1="0"
              x2={volume.plotWidth}
              y1={VOLUME_HEIGHT - VOLUME_BOTTOM}
              y2={VOLUME_HEIGHT - VOLUME_BOTTOM}
              stroke="var(--axis)"
              strokeWidth="1"
            />
            {hoverX !== null ? (
              <line
                x1={hoverX}
                x2={hoverX}
                y1="0"
                y2={VOLUME_HEIGHT - VOLUME_BOTTOM}
                stroke="var(--ink-2)"
                strokeWidth="1"
              />
            ) : null}
          </>
        ) : null}
      </svg>
      <svg
        width="100%"
        height={AXIS_HEIGHT}
        className="block cursor-ew-resize touch-none select-none"
        aria-hidden="true"
        focusable="false"
        onPointerDown={onAxisDown}
        onPointerMove={onAxisMove}
        onPointerUp={() => (zoomRef.current = null)}
        onPointerCancel={() => (zoomRef.current = null)}
        onDoubleClick={onAxisReset}
      >
        <title>Time, UTC. Drag sideways to zoom, double click to reset.</title>
        {volume
          ? volume.times.map((tick) => (
              <text
                key={tick.label}
                data-time-label=""
                x={tick.x}
                y="16"
                textAnchor="middle"
                fontSize="12"
                fill="var(--ink-2)"
                style={{ fontVariantNumeric: "tabular-nums" }}
              >
                {tick.label}
              </text>
            ))
          : null}
      </svg>
    </div>
  );
}

function Field({ name, value, wide }: { name: string; value: string; wide?: boolean }) {
  return (
    <span className={"inline-flex items-baseline gap-1.5 " + (wide ? "min-w-[9.5em]" : "")}>
      <span className="text-ink-2">{name}</span>
      <span className="num font-medium text-ink">{value}</span>
    </span>
  );
}

/** One line that reads the candle under the crosshair, or the newest one. No floating box. */
function Readout({
  slot,
  decimals,
  base,
  interval,
  live,
}: {
  slot: Slot | null;
  decimals: number;
  base: string;
  interval: Interval;
  live: boolean;
}) {
  const candle: Candle | null = slot?.candle ?? null;
  const time = slot ? fmtTime(slot.time, { seconds: interval === "1s" }) + " UTC" : "";
  return (
    <p
      className="flex min-h-[3em] flex-wrap content-start items-baseline gap-x-4 gap-y-0.5 text-caption sm:min-h-[1.5em]"
      data-readout={slot ? slot.time : ""}
    >
      <span className="num min-w-[8.5em] font-medium text-ink">
        {slot ? time : "No candle yet"}
      </span>
      {slot && !candle ? (
        <span className="text-ink-2">No trade in this window: no candle.</span>
      ) : null}
      {candle ? (
        <>
          <Field name="Open" value={fmtPrice(candle.open, decimals)} />
          <Field name="High" value={fmtPrice(candle.high, decimals)} />
          <Field name="Low" value={fmtPrice(candle.low, decimals)} />
          <Field name="Close" value={fmtPrice(candle.close, decimals)} />
          <Field name="Trades" value={fmtFixed(candle.trade_count, 0)} />
          <Field name="Volume" value={fmtQty(candle.volume) + " " + base} />
          <Field
            name="Bought"
            value={fmtPercent(candle.volume > 0 ? candle.buy_volume / candle.volume : null)}
          />
          <span className="text-ink-2">
            {!candle.closed
              ? "open minute, not final"
              : live
                ? "newest closed candle"
                : "closed, final"}
          </span>
        </>
      ) : null}
    </p>
  );
}
