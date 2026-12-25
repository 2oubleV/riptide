/**
 * Candlesticks drawn through the custom series interface of lightweight-charts. They look
 * like the library's own candles (rising hollow, falling filled, a wick outside the body),
 * with one difference the library does not offer: the body has a maximum width. When a
 * handful of one minute candles share the whole plot, each keeps the weight of a mark
 * instead of becoming a block as wide as its time slot.
 */
import {
  customSeriesDefaultOptions,
  type CustomData,
  type CustomSeriesOptions,
  type CustomSeriesPricePlotValues,
  type CustomSeriesWhitespaceData,
  type ICustomSeriesPaneRenderer,
  type ICustomSeriesPaneView,
  type PaneRendererCustomData,
  type PriceToCoordinateConverter,
  type Time,
} from "lightweight-charts";

export interface CandleData extends CustomData<Time> {
  open: number;
  high: number;
  low: number;
  close: number;
  /** False for a window Flink has not closed yet: drawn faded, it will still change. */
  final: boolean;
}

export interface CandleOptions extends CustomSeriesOptions {
  upColor: string;
  downColor: string;
  /** The surface behind the plot: the inside of a hollow candle. */
  surface: string;
  /** Opacity of a candle that is not final. */
  fade: number;
  /** Largest body, in CSS pixels, whatever the room a time slot has. */
  maxBodyWidth: number;
}

type Target = Parameters<ICustomSeriesPaneRenderer["draw"]>[0];
type Scope = Parameters<Parameters<Target["useBitmapCoordinateSpace"]>[0]>[0];

/** Body width for a time slot, in device pixels: the rule lightweight-charts itself uses. */
export function bodyWidth(barSpacing: number, pixelRatio: number, maxCssWidth: number): number {
  let width: number;
  if (barSpacing >= 2.5 && barSpacing <= 4) {
    width = Math.floor(3 * pixelRatio);
  } else {
    // All of a narrow slot, 80% of a wide one.
    const share = 1 - (0.2 * Math.atan(Math.max(4, barSpacing) - 4)) / (Math.PI * 0.5);
    width = Math.min(Math.floor(barSpacing * share * pixelRatio), Math.floor(barSpacing * pixelRatio));
  }
  const line = Math.max(1, Math.floor(pixelRatio));
  width = Math.max(line, Math.min(width, Math.floor(maxCssWidth * pixelRatio)));
  // Same parity as the 1 px wick and the crosshair, so that both stay centred on the body.
  if (width >= 2 && width % 2 !== line % 2) width -= 1;
  return width;
}

class CandleRenderer implements ICustomSeriesPaneRenderer {
  private data: PaneRendererCustomData<Time, CandleData> | null = null;
  private options: CandleOptions | null = null;

  set(data: PaneRendererCustomData<Time, CandleData>, options: CandleOptions): void {
    this.data = data;
    this.options = options;
  }

  draw(target: Target, priceToCoordinate: PriceToCoordinateConverter): void {
    target.useBitmapCoordinateSpace((scope) => this.paint(scope, priceToCoordinate));
  }

  private paint(scope: Scope, y: PriceToCoordinateConverter): void {
    const data = this.data;
    const options = this.options;
    if (!data || !options || data.bars.length === 0 || data.visibleRange === null) return;
    const { context: ctx, horizontalPixelRatio: hr, verticalPixelRatio: vr } = scope;
    const line = Math.max(1, Math.floor(hr));
    const width = bodyWidth(data.barSpacing, hr, options.maxBodyWidth);
    const hollowFits = width > 2 * line;
    let previousEdge: number | null = null;
    ctx.save();
    for (let i = data.visibleRange.from; i < data.visibleRange.to; i++) {
      const bar = data.bars[i];
      const candle = bar.originalData;
      if (typeof candle.close !== "number") continue;
      const openY = y(candle.open);
      const closeY = y(candle.close);
      const highY = y(candle.high);
      const lowY = y(candle.low);
      if (openY === null || closeY === null || highY === null || lowY === null) continue;
      const centre = Math.round(bar.x * hr);
      let left = centre - Math.floor(width * 0.5);
      const right = left + width - 1;
      if (previousEdge !== null) left = Math.min(Math.max(previousEdge + 1, left), right);
      previousEdge = right;
      const span = right - left + 1;
      const top = Math.round(Math.min(openY, closeY) * vr);
      const bottom = Math.round(Math.max(openY, closeY) * vr);
      const high = Math.round(highY * vr);
      const low = Math.round(lowY * vr);
      const height = bottom - top + 1;
      const rising = candle.close >= candle.open;

      ctx.globalAlpha = candle.final ? 1 : options.fade;
      ctx.fillStyle = rising ? options.upColor : options.downColor;
      // The wick, above and below the body only.
      const wickLeft = Math.min(Math.max(centre - Math.floor(line * 0.5), left), right);
      const wick = Math.min(line, span);
      if (top > high) ctx.fillRect(wickLeft, high, wick, top - high);
      if (low > bottom) ctx.fillRect(wickLeft, bottom + 1, wick, low - bottom);
      if (rising && hollowFits && span > 2 * line && height > 2 * line) {
        // Hollow: a frame in the series colour, the surface inside.
        ctx.fillRect(left, top, span, line);
        ctx.fillRect(left, bottom - line + 1, span, line);
        ctx.fillRect(left, top + line, line, height - 2 * line);
        ctx.fillRect(right - line + 1, top + line, line, height - 2 * line);
        ctx.globalAlpha = 1;
        ctx.fillStyle = options.surface;
        ctx.fillRect(left + line, top + line, span - 2 * line, height - 2 * line);
      } else {
        ctx.fillRect(left, top, span, height);
      }
    }
    ctx.restore();
  }
}

export class CandleSeries implements ICustomSeriesPaneView<Time, CandleData, CandleOptions> {
  private readonly view = new CandleRenderer();

  renderer(): ICustomSeriesPaneRenderer {
    return this.view;
  }

  update(data: PaneRendererCustomData<Time, CandleData>, options: CandleOptions): void {
    this.view.set(data, options);
  }

  /** Lowest, highest and current price of a candle: what the price scale fits. */
  priceValueBuilder(candle: CandleData): CustomSeriesPricePlotValues {
    return [candle.low, candle.high, candle.close];
  }

  isWhitespace(
    data: CandleData | CustomSeriesWhitespaceData<Time>,
  ): data is CustomSeriesWhitespaceData<Time> {
    return (data as Partial<CandleData>).close === undefined;
  }

  defaultOptions(): CandleOptions {
    return {
      ...customSeriesDefaultOptions,
      // Placeholders: the chart passes the design tokens of the current theme.
      upColor: "#257de0",
      downColor: "#ec4647",
      surface: "#ffffff",
      fade: 0.42,
      maxBodyWidth: 24,
    };
  }
}
