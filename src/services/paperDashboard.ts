import path from 'node:path';
import { getHeapStatistics } from 'node:v8';
import { OpenLiquidityV2ReplicaCollector } from './openLiquidityV2Replica';
import { PURPLE_LINE_SETUPS } from './purpleLineSetup';
import { SpotZoneSwitch } from './spotZoneSwitch';
import { mapDirectionFromAlert } from './decentraderGapMonitor';
import { OpenLiquidityV2EthTradeMonitor, reconstructReplicaIntrusions, sideCounts, signatureForAlert } from './openLiquidityV2EthTradeMonitor';
import { isOptionalZoneMarket, OptionalZoneMarket, OPTIONAL_ZONE_MARKETS, paperDataWindow, optionalZones, zoneOptedIn } from './paperMarkets';

const HOUR = 3600000;
const closedThrough = () => Math.floor(Date.now() / HOUR) * HOUR;
const dashboards = new Map<OptionalZoneMarket, PaperDashboard>();
let queue = Promise.resolve();

function createReplica(market: OptionalZoneMarket) {
  const config = PURPLE_LINE_SETUPS[market];
  return new OpenLiquidityV2ReplicaCollector({ ...config, market,
    historyDirectoryName: 'open-liquidity-v2-' + config.asset.toLowerCase() });
}

export function createZonePair(market: OptionalZoneMarket) {
  const { asset, symbol, priceStepUsd } = PURPLE_LINE_SETUPS[market];
  const { env } = optionalZones[market];
  const prefix = 'OPEN_LIQUIDITY_V2_' + asset;
  const collector = createReplica(market);
  const monitor = new OpenLiquidityV2EthTradeMonitor(collector, {
    market, asset, symbol, priceStep: priceStepUsd, tradeCapable: true, refreshLatestClosedHour: true,
    enabledEnv: env, autoTradeEnv: env, inheritDecentraderAutoTrade: false,
    stateFileEnv: prefix + '_TRADE_STATE_FILE', stateFileName: 'open-liquidity-v2-' + asset.toLowerCase() + '-trade-state.json',
    strategyPrefix: 'open_liquidity_v2_' + asset.toLowerCase(),
    edgeBufferEnv: prefix + '_TP1_EDGE_FRONT_RUN_USD', coinGlassMinUsdEnv: 'COINGLASS_WHALE_' + asset + '_LEVEL_MIN_USD',
    coinGlassMaxDistanceEnv: 'COINGLASS_TP_CONFLUENCE_' + asset + '_MAX_DISTANCE_USD', coinGlassMaxDistanceUsd: priceStepUsd * 5
  });
  return { collector, monitor };
}

// Bind once per process. A dashboard request can never opt in or create a trade monitor.
export const liveZonePairs = new Map(OPTIONAL_ZONE_MARKETS.filter(zoneOptedIn).map(m => [m, createZonePair(m)]));

export function paperDashboard(market: string) {
  if (!isOptionalZoneMarket(market) || liveZonePairs.has(market)) return;
  if (!dashboards.has(market)) dashboards.set(market, new PaperDashboard(market));
  return dashboards.get(market)!;
}

// Demand only: no startup fetch, trade monitor, exchange client, alert handler or hourly poll.
export class PaperDashboard {
  private readonly replica: OpenLiquidityV2ReplicaCollector;
  private readonly zone: SpotZoneSwitch;
  private pending?: Promise<void>;
  private readyThrough = 0;
  private retryAt = 0;
  private history: any[] = [];
  readonly execution = { observeOnly: true, autoTradeEnabled: false, manualEnabled: false, alertsEnabled: false };

  constructor(readonly market: OptionalZoneMarket) {
    this.replica = createReplica(market);
    this.zone = new SpotZoneSwitch(market, path.join(this.replica.historyDirectory(), 'paper-zone.json'));
  }

  getStatus() {
    return { ...this.replica.getStatus(), observeOnly: true, liveReplayReady: this.readyThrough === closedThrough(),
      onDemand: true, retryAt: this.retryAt || undefined };
  }

  historyDirectory() { return this.replica.historyDirectory(); }

  getZoneStatus() {
    const close = closedThrough();
    return { market: this.market, enabled: true, expectedThrough: close, ...this.execution, ...this.zone.status(close) };
  }

  snapshot() {
    return { ...this.execution, tradePlan: null, intrusionBenchmarks: {
      totalRecords: this.history.length, history: this.history, recent: this.history.slice(0, 12) } };
  }

  private async update() {
    const { heapUsed, rss } = process.memoryUsage();
    if (!paperDataWindow() || heapUsed > .78 * getHeapStatistics().heap_size_limit || rss > 420 * 1024 ** 2) {
      throw new Error('Paper refresh deferred for live workloads.');
    }
    const close = closedThrough();
    if (!this.replica.getStatus().liveReplayReady) await this.replica.refresh();
    else await this.replica.refreshForLatestClosedHour();
    const payload = await this.replica.getPayload();
    if (payload.source.market !== this.market || payload.frames.at(-1)?.startedAtMs + HOUR !== close ||
        close !== closedThrough()) throw new Error('Waiting for current Spot hour.');
    if (this.readyThrough !== close) {
      this.history = reconstructReplicaIntrusions(payload, payload.frames[0].t).alerts.map(alert => ({
        ...alert, direction: mapDirectionFromAlert(alert) || 'mixed', sideCounts: sideCounts(alert),
        signature: signatureForAlert(alert, this.market)
      })).reverse();
      this.readyThrough = close;
    }
    // Unknown phase must not prevent the independently verified map from loading.
    await this.zone.advance(close, payload, this.history.filter(row => row.timestamp === payload.frames.at(-1).t));
  }

  async getPayload() {
    const needsUpdate = this.readyThrough !== closedThrough() || this.getZoneStatus().phase === 'unknown';
    if (needsUpdate && !this.pending && Date.now() >= this.retryAt && paperDataWindow()) {
      const task = queue.then(() => this.update()).catch(error => {
        this.retryAt = Date.now() + 60000;
        console.warn('Paper market verification deferred:', this.market, (error as Error).message);
      }).finally(() => { this.pending = undefined; });
      this.pending = queue = task;
    }
    await this.pending;
    if (this.readyThrough !== closedThrough()) throw new Error('Paper market awaiting verified Spot close.');
    return this.replica.getPayload();
  }
}
