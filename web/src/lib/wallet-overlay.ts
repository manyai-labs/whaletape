/** Lazy-only reactive signal store for plotting Wallet Backtest trades & pinned live wallet levels
 *  directly on the linked chart (`WhaleChart.tsx`). Adds 0 bytes to `app js`. */

import { createSignal } from 'solid-js';
import type { WalletChartOverlay } from './wallet-overlay-logic';

export * from './wallet-overlay-logic';

const [overlay, setOverlay] = createSignal<WalletChartOverlay | null>(null);

export const walletChartOverlay = overlay;
export const setWalletChartOverlay = (next: WalletChartOverlay | null): void => {
  setOverlay(next);
};
export const clearWalletChartOverlay = (): void => {
  setOverlay(null);
};
