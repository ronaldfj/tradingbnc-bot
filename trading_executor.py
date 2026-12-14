"""
Consume órdenes de una cola y ejecuta el ciclo de vida completo en Binance:
- LONG (BUY): Spot — sizing en USDT fijo -> validación de saldo -> orden de mercado -> OCO de TP/SL.
- SHORT (SELL): Futures USDT-M (si FUTURES_SHORTS) — en Spot no se puede vender en corto
  sin tener la moneda. Venta a mercado + TAKE_PROFIT_MARKET/STOP_MARKET con closePosition.
Ver CLAUDE.md para el detalle de arquitectura y el porqué de cada decisión.
"""
import asyncio
from binance.client import Client
from binance.exceptions import BinanceAPIException
import os
import math
from dotenv import load_dotenv
import logging

load_dotenv()
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

API_KEY            = os.getenv('BINANCE_API_KEY')
API_SECRET         = os.getenv('BINANCE_API_SECRET')
TESTNET            = os.getenv('BINANCE_TESTNET', 'True').lower() == 'true'
# El testnet de Spot (testnet.binance.vision) usa claves propias: separarlas deja
# las claves reales en BINANCE_API_* listas para volver a real cambiando solo BINANCE_TESTNET.
SPOT_TESTNET_API_KEY    = os.getenv('BINANCE_SPOT_TESTNET_API_KEY')
SPOT_TESTNET_API_SECRET = os.getenv('BINANCE_SPOT_TESTNET_API_SECRET')
TRADE_SIZE_USD = float(os.getenv('TRADE_SIZE_USD', '10.0'))

# ── Futures USDT-M (solo SHORT) ──────────────────────────────────────────────
# Testnet por default e independiente de BINANCE_TESTNET: pasar shorts a real
# tiene que ser una decisión explícita. El testnet de Futures
# (testnet.binancefuture.com) usa claves propias, distintas del testnet de Spot.
FUTURES_SHORTS           = os.getenv('FUTURES_SHORTS', 'True').lower() == 'true'
FUTURES_TESTNET          = os.getenv('BINANCE_FUTURES_TESTNET', 'True').lower() == 'true'
FUTURES_API_KEY          = os.getenv('BINANCE_FUTURES_API_KEY') or API_KEY
FUTURES_API_SECRET       = os.getenv('BINANCE_FUTURES_API_SECRET') or API_SECRET
FUTURES_LEVERAGE         = int(os.getenv('FUTURES_LEVERAGE', '1'))
# Tope de notional por trade: la qty viene de la señal (riesgo fijo / distancia al SL),
# y un SL muy pegado dispararía el tamaño.
FUTURES_MAX_NOTIONAL_USD = float(os.getenv('FUTURES_MAX_NOTIONAL_USD', '5000'))


def spot_credentials():
    """
    Claves de Spot según el modo. En testnet usa BINANCE_SPOT_TESTNET_API_*;
    si faltan, cae a BINANCE_API_* (comportamiento previo) y lo advierte, porque
    unas claves reales en el testnet dan -2015 en cada orden.
    """
    if not TESTNET:
        return API_KEY, API_SECRET
    if SPOT_TESTNET_API_KEY and SPOT_TESTNET_API_SECRET:
        return SPOT_TESTNET_API_KEY, SPOT_TESTNET_API_SECRET
    logger.warning(
        "BINANCE_TESTNET=True sin BINANCE_SPOT_TESTNET_API_KEY/SECRET: se usan BINANCE_API_*. "
        "Si son claves reales, Binance las rechaza en el testnet (-2015)."
    )
    return API_KEY, API_SECRET


class TradingExecutor:
    """
    Un TradingExecutor por bot. `notify_fn` es la función async usada para
    reportar progreso/errores hacia afuera (normalmente TelegramBotListener.send_report).
    """

    def __init__(self, order_queue, notify_fn=None):
        self.order_queue = order_queue
        self.notify_fn = notify_fn
        if TESTNET:
            key, secret = spot_credentials()
            self.client = Client(key, secret, testnet=True)
            logger.info("Modo TESTNET (simulación)")
        else:
            self.client = Client(API_KEY, API_SECRET)
            logger.info(f"Modo REAL | Tamaño por trade: ${TRADE_SIZE_USD:.2f} USDT")
        # Cliente de Futures: perezoso (el constructor de Client hace un ping de red).
        self._futures_client = None
        self._futures_filters_cache = {}
        if FUTURES_SHORTS:
            logger.info(
                f"SHORT → Futures USDT-M ({'TESTNET' if FUTURES_TESTNET else 'REAL'}) | "
                f"leverage {FUTURES_LEVERAGE}x | tope notional ${FUTURES_MAX_NOTIONAL_USD:,.0f}"
            )

    @property
    def futures_client(self):
        if self._futures_client is None:
            self._futures_client = Client(FUTURES_API_KEY, FUTURES_API_SECRET, testnet=FUTURES_TESTNET)
        return self._futures_client

    @futures_client.setter
    def futures_client(self, client):
        self._futures_client = client

    # ── Arranque ──────────────────────────────────────────────────────────────
    async def start(self):
        logger.info("Executor esperando órdenes...")
        while True:
            order = await self.order_queue.get()
            logger.info(f"Procesando orden: {order}")
            try:
                await self.execute_order(order)
            except Exception as e:
                # Una orden individual mal formada o un error inesperado no debe
                # tumbar el loop entero (y con él, todo el bot vía asyncio.gather).
                logger.exception(f"Error inesperado procesando orden {order}: {e}")
                await self.report(f"❌ Error inesperado procesando orden: {e}")

    # ── Helpers de precisión Binance ──────────────────────────────────────────
    def _precision_from_step(self, step: float, default: int = 8) -> int:
        """Decimales que admite un step/tick size de Binance (ej. 0.00001 → 5)."""
        if step <= 0:
            return default
        return max(0, round(-math.log10(step)))

    def _round_step(self, qty: float, step: float) -> float:
        """Redondea qty al step_size correcto sin notación científica."""
        if step <= 0:
            return qty
        precision = self._precision_from_step(step)
        return round(math.floor(qty / step) * step, precision)

    def _get_symbol_filters(self, symbol: str) -> dict:
        """
        Lee de una sola vez los filtros de Binance necesarios para dimensionar
        y validar una orden (antes se llamaba get_symbol_info por separado para
        step_size, tick_size y min_notional: 3 requests por orden). Si Binance
        no responde o cambia el formato de filtros, cae a valores conservadores
        y deja constancia en el log en vez de fallar en silencio.
        """
        try:
            info = self.client.get_symbol_info(symbol)
            filters = {f['filterType']: f for f in info['filters']}

            step_size = float(filters['LOT_SIZE']['stepSize'])
            min_qty = float(filters['LOT_SIZE']['minQty'])
            tick_size = float(filters['PRICE_FILTER']['tickSize'])

            notional_filter = filters.get('MIN_NOTIONAL') or filters.get('NOTIONAL') or {}
            min_notional = float(notional_filter.get('minNotional', notional_filter.get('minVal', 0))) or 5.0

            return {
                'step_size': step_size,
                'min_qty': min_qty,
                'price_precision': self._precision_from_step(tick_size, default=2),
                'min_notional': min_notional,
                'base_asset': info.get('baseAsset') or symbol.replace('USDT', ''),
            }
        except Exception as e:
            logger.warning(f"No se pudieron leer los filtros de {symbol}, usando fallback conservador: {e}")
            return {
                'step_size': 0.00001,
                'min_qty': 0.00001,
                'price_precision': 2,
                'min_notional': 5.0,
                'base_asset': symbol.replace('USDT', ''),
            }

    # ── Ejecución ─────────────────────────────────────────────────────────────
    async def execute_order(self, order):
        """
        Ciclo de vida completo de una orden:
        1) precio actual, 2) sizing en TRADE_SIZE_USD + validación de mínimos,
        3) verificación de saldo, 4) orden de mercado, 5) OCO de TP/SL al
        precio real de fill. Cualquier fallo reporta y corta ahí (no reintenta).
        """
        if order['side'] == 'SELL' and FUTURES_SHORTS:
            return await self.execute_futures_short(order)

        symbol   = order['symbol']
        side     = order['side']           # 'BUY' | 'SELL'
        tp_pct   = order['tp_percent']     # porcentaje, ej: 4.11
        sl_pct   = order['sl_percent']     # porcentaje, ej: 4.00

        # 1 — Precio actual
        try:
            ticker      = self.client.get_symbol_ticker(symbol=symbol)
            entry_price = float(ticker['price'])
        except BinanceAPIException as e:
            logger.error(f"Error obteniendo precio: {e}")
            return

        # 2 — Sizing fijo en USDT
        raw_qty = TRADE_SIZE_USD / entry_price

        filters       = self._get_symbol_filters(symbol)
        step_size     = filters['step_size']
        min_qty       = filters['min_qty']
        base_asset    = filters['base_asset']
        quantity      = self._round_step(raw_qty, step_size)
        qty_precision = self._precision_from_step(step_size)
        qty_str       = f"{quantity:.{qty_precision}f}"

        if quantity < min_qty:
            msg = (
                f"Sizing fallido para {symbol}\n"
                f"  Trade size: ${TRADE_SIZE_USD:.2f} USDT | Precio entrada: ${entry_price:,.2f}\n"
                f"  qty calculada: {raw_qty:.8f} → redondeada: {quantity} (mínimo: {min_qty})\n"
                f"  Trade size mínimo necesario: ${min_qty * entry_price:.2f} USDT"
            )
            logger.error(msg)
            await self.report(f"⚠️ {msg}")
            return

        cost_usd     = quantity * entry_price
        min_notional = filters['min_notional']
        logger.info(
            f"Sizing: trade=${TRADE_SIZE_USD:.2f} entry=${entry_price:,.2f}"
            f" → qty={qty_str} (~${cost_usd:.2f} USDT, mín notional=${min_notional:.2f})"
        )

        if cost_usd < min_notional:
            msg = (
                f"Notional insuficiente para {symbol}\n"
                f"  Orden: {qty_str} × ${entry_price:,.2f} = ${cost_usd:.2f} USDT\n"
                f"  Mínimo requerido: ${min_notional:.2f} USDT\n"
                f"  Subí TRADE_SIZE_USD a al menos ${min_notional:.2f} en el .env"
            )
            logger.error(msg)
            await self.report(f"⚠️ {msg}")
            return

        # 3 — Verificar saldo antes de operar
        try:
            account = self.client.get_account()
            balances = {b['asset']: float(b['free']) for b in account['balances'] if float(b['free']) > 0}
            usdt_free = balances.get('USDT', 0.0)
            base_free = balances.get(base_asset, 0.0)
            logger.info(f"Saldo disponible — USDT: {usdt_free:.2f} | {base_asset}: {base_free:.6f}")

            if side == 'BUY' and usdt_free < cost_usd:
                msg = (
                    f"Saldo insuficiente para {symbol}\n"
                    f"  Necesario: ${cost_usd:.2f} USDT | Disponible: ${usdt_free:.2f} USDT"
                )
                logger.error(msg)
                await self.report(f"⚠️ {msg}")
                return
            if side == 'SELL' and base_free < quantity:
                msg = (
                    f"Saldo insuficiente de {base_asset} para {symbol}\n"
                    f"  Necesario: {quantity} | Disponible: {base_free:.6f}"
                )
                logger.error(msg)
                await self.report(f"⚠️ {msg}")
                return
        except BinanceAPIException as e:
            logger.warning(f"No se pudo verificar saldo: {e}")

        # 4 — Orden de mercado
        try:
            if side == 'BUY':
                resp = self.client.order_market_buy(symbol=symbol, quantity=qty_str)
            else:
                resp = self.client.order_market_sell(symbol=symbol, quantity=qty_str)

            # Precio real de ejecución (media ponderada de fills)
            fills = resp.get('fills', [])
            if fills:
                total_qty   = sum(float(f['qty']) for f in fills)
                entry_price = sum(float(f['price']) * float(f['qty']) for f in fills) / total_qty

            # Saldo real disponible después de la orden (fuente de verdad para la OCO)
            try:
                acct      = self.client.get_account()
                available = next(
                    (float(b['free']) for b in acct['balances'] if b['asset'] == base_asset), 0.0
                )
                safe_qty  = self._round_step(available, step_size)
                qty_str   = f"{safe_qty:.{qty_precision}f}"
                logger.info(f"Saldo real post-compra: {available:.8f} {base_asset} → OCO qty: {qty_str}")
            except Exception as e:
                logger.warning(f"No se pudo leer saldo post-compra: {e}")
                # fallback: descontar comisión de fills
                if fills:
                    commission = sum(float(f['commission']) for f in fills if f.get('commissionAsset') == base_asset)
                    net_qty    = self._round_step(total_qty - commission, step_size)
                    qty_str    = f"{net_qty:.{qty_precision}f}"

            cost_usd  = quantity * entry_price
            order_id  = resp.get('orderId', '?')
            status    = resp.get('status', '?')
            logger.info(f"Orden ejecutada: {resp}")
            await self.report(
                f"✅ Entrada ejecutada\n"
                f"  Par: {symbol} | Dir: {'LONG' if side == 'BUY' else 'SHORT'}\n"
                f"  ID: {order_id} | Estado: {status}\n"
                f"  Precio: ${entry_price:,.4f} | Qty: {qty_str}\n"
                f"  Costo: ~${cost_usd:.2f} USDT"
            )
        except BinanceAPIException as e:
            logger.error(f"Error en orden: {e}")
            await self.report(f"❌ Error entrada {symbol}: {e}")
            return

        # 5 — TP y SL al precio real de entrada
        price_precision = filters['price_precision']
        if side == 'BUY':
            tp_price = round(entry_price * (1 + tp_pct / 100), price_precision)
            sl_price = round(entry_price * (1 - sl_pct / 100), price_precision)
            exit_side = 'SELL'
        else:
            tp_price = round(entry_price * (1 - tp_pct / 100), price_precision)
            sl_price = round(entry_price * (1 + sl_pct / 100), price_precision)
            exit_side = 'BUY'

        try:
            # Nueva API Binance: /api/v3/orderList/oco requiere aboveType/belowType
            if exit_side == 'SELL':
                # Salida LONG: TP arriba (LIMIT_MAKER), SL abajo (STOP_LOSS_LIMIT)
                oco_params = dict(
                    symbol=symbol, side='SELL', quantity=qty_str,
                    aboveType='LIMIT_MAKER', abovePrice=str(tp_price),
                    belowType='STOP_LOSS_LIMIT',
                    belowStopPrice=str(sl_price), belowPrice=str(sl_price),
                    belowTimeInForce='GTC',
                )
            else:
                # Salida SHORT: SL arriba (STOP_LOSS_LIMIT), TP abajo (LIMIT_MAKER)
                oco_params = dict(
                    symbol=symbol, side='BUY', quantity=qty_str,
                    aboveType='STOP_LOSS_LIMIT',
                    aboveStopPrice=str(sl_price), abovePrice=str(sl_price),
                    aboveTimeInForce='GTC',
                    belowType='LIMIT_MAKER', belowPrice=str(tp_price),
                )
            oco_resp   = self.client._post('orderList/oco', signed=True, data=oco_params)
            list_id    = oco_resp.get('orderListId', '?')
            oco_status = oco_resp.get('listStatusType', '?')
            orders     = oco_resp.get('orders', [])
            ids        = ' / '.join(str(o['orderId']) for o in orders) if orders else '?'
            logger.info(f"OCO colocado — TP ${tp_price} / SL ${sl_price} | resp: {oco_resp}")
            await self.report(
                f"🎯 OCO colocado\n"
                f"  ListID: {list_id} | Estado: {oco_status}\n"
                f"  IDs órdenes: {ids}\n"
                f"  TP: ${tp_price:,.2f} (+{tp_pct}%) | SL: ${sl_price:,.2f} (-{sl_pct}%)"
            )
        except BinanceAPIException as e:
            logger.error(f"Error OCO: {e}")
            await self.report(f"⚠️ Orden entrada OK pero error en OCO: {e}")

    # ── Futures USDT-M: SHORT ────────────────────────────────────────────────
    def _round_tick(self, price: float, tick: float) -> float:
        if tick <= 0:
            return price
        return round(round(price / tick) * tick, self._precision_from_step(tick))

    def _get_futures_filters(self, symbol: str) -> dict:
        """Filtros de Futures (distintos de Spot: MARKET_LOT_SIZE, MIN_NOTIONAL.notional)."""
        if symbol in self._futures_filters_cache:
            return self._futures_filters_cache[symbol]
        info = self.futures_client.futures_exchange_info()
        sym = next((x for x in info['symbols'] if x['symbol'] == symbol), None)
        if sym is None:
            raise ValueError(f"{symbol} no existe en Binance Futures USDT-M")
        f = {x['filterType']: x for x in sym['filters']}
        lot = f.get('MARKET_LOT_SIZE') or f['LOT_SIZE']
        # MARKET_LOT_SIZE puede traer stepSize 0 en algunos símbolos → usar LOT_SIZE
        step = float(lot['stepSize']) or float(f['LOT_SIZE']['stepSize'])
        result = {
            'step_size': step,
            'min_qty': max(float(lot['minQty']), float(f['LOT_SIZE']['minQty'])),
            'max_qty': float(lot.get('maxQty') or 0) or float('inf'),
            'tick_size': float(f['PRICE_FILTER']['tickSize']),
            'min_notional': float((f.get('MIN_NOTIONAL') or {}).get('notional', 5.0)),
        }
        self._futures_filters_cache[symbol] = result
        return result

    async def execute_futures_short(self, order):
        """
        SHORT en Futures USDT-M (one-way mode, margen ISOLATED):
        1) precio, filtros y qty (de la señal, por riesgo; tope FUTURES_MAX_NOTIONAL_USD),
        2) no abrir si ya hay posición en el símbolo, 3) margen/leverage + saldo,
        4) venta a mercado, 5) TP (TAKE_PROFIT_MARKET) y SL (STOP_MARKET) con
        closePosition sobre el precio real de fill. Si el SL no se puede colocar,
        cierra la posición a mercado: nunca deja un short sin stop.
        """
        fc     = self.futures_client
        symbol = order['symbol']
        tp_pct = order['tp_percent']
        sl_pct = order['sl_percent']
        mode   = 'TESTNET' if FUTURES_TESTNET else 'REAL'

        # 1 — Precio + filtros + sizing
        try:
            price   = float(fc.futures_symbol_ticker(symbol=symbol)['price'])
            filters = self._get_futures_filters(symbol)
        except (BinanceAPIException, ValueError, KeyError) as e:
            logger.error(f"Futures {symbol}: no se pudo leer precio/filtros: {e}")
            await self.report(f"❌ SHORT {symbol} (Futures {mode}): no se pudo leer precio/filtros: {e}")
            return

        step = filters['step_size']
        raw_qty = float(order.get('quantity') or 0) or (TRADE_SIZE_USD / price)
        capped = False
        if raw_qty * price > FUTURES_MAX_NOTIONAL_USD:
            raw_qty = FUTURES_MAX_NOTIONAL_USD / price
            capped = True
        qty = min(self._round_step(raw_qty, step), filters['max_qty'])
        qty_str = f"{qty:.{self._precision_from_step(step)}f}"
        notional = qty * price

        if qty < filters['min_qty'] or notional < filters['min_notional']:
            msg = (
                f"Sizing fallido para SHORT {symbol} (Futures {mode})\n"
                f"  qty {qty_str} × ${price:,.4f} = ${notional:.2f} "
                f"(mín qty {filters['min_qty']}, mín notional ${filters['min_notional']:.2f})"
            )
            logger.error(msg)
            await self.report(f"⚠️ {msg}")
            return

        # 2 — No duplicar: si ya hay posición abierta en el símbolo, no abrir otra
        try:
            positions = fc.futures_position_information(symbol=symbol)
            open_amt = sum(float(p.get('positionAmt', 0)) for p in positions)
            if open_amt != 0:
                msg = f"Ya hay una posición abierta en {symbol} (qty {open_amt}); no se abre otra."
                logger.warning(msg)
                await self.report(f"⚠️ SHORT {symbol} (Futures {mode}): {msg}")
                return
        except BinanceAPIException as e:
            logger.warning(f"No se pudo leer posición de {symbol}: {e}")

        # 3 — Margen aislado + leverage + saldo
        try:
            fc.futures_change_margin_type(symbol=symbol, marginType='ISOLATED')
        except BinanceAPIException as e:
            if getattr(e, 'code', None) != -4046:  # -4046: ya estaba en ISOLATED
                logger.warning(f"No se pudo fijar margen ISOLATED en {symbol}: {e}")
        try:
            fc.futures_change_leverage(symbol=symbol, leverage=FUTURES_LEVERAGE)
        except BinanceAPIException as e:
            logger.error(f"No se pudo fijar leverage {FUTURES_LEVERAGE}x en {symbol}: {e}")
            await self.report(f"❌ SHORT {symbol} (Futures {mode}): no se pudo fijar leverage: {e}")
            return

        margin_needed = notional / FUTURES_LEVERAGE
        try:
            balances = fc.futures_account_balance()
            usdt = next((b for b in balances if b.get('asset') == 'USDT'), {})
            available = float(usdt.get('availableBalance', usdt.get('balance', 0)))
            logger.info(f"Futures saldo USDT disponible: {available:.2f} | margen necesario: {margin_needed:.2f}")
            if available < margin_needed:
                msg = (
                    f"Margen insuficiente para SHORT {symbol} (Futures {mode})\n"
                    f"  Necesario: ${margin_needed:.2f} USDT ({FUTURES_LEVERAGE}x) | Disponible: ${available:.2f} USDT"
                )
                logger.error(msg)
                await self.report(f"⚠️ {msg}")
                return
        except BinanceAPIException as e:
            logger.warning(f"No se pudo verificar saldo de Futures: {e}")

        # 4 — Venta a mercado
        try:
            resp = fc.futures_create_order(
                symbol=symbol, side='SELL', type='MARKET',
                quantity=qty_str, newOrderRespType='RESULT',
            )
            entry_price = float(resp.get('avgPrice') or 0) or price
            filled_qty  = float(resp.get('executedQty') or qty)
            logger.info(f"Futures SHORT ejecutado: {resp}")
            await self.report(
                f"✅ SHORT ejecutado (Futures {mode})\n"
                f"  Par: {symbol} | ID: {resp.get('orderId', '?')} | Estado: {resp.get('status', '?')}\n"
                f"  Precio: ${entry_price:,.4f} | Qty: {filled_qty:g} | Notional: ~${filled_qty * entry_price:,.2f}\n"
                f"  Leverage: {FUTURES_LEVERAGE}x aislado"
                + (f"\n  ⚠️ Qty recortada al tope de ${FUTURES_MAX_NOTIONAL_USD:,.0f}" if capped else "")
            )
        except BinanceAPIException as e:
            logger.error(f"Error en SHORT Futures {symbol}: {e}")
            await self.report(f"❌ Error entrada SHORT {symbol} (Futures {mode}): {e}")
            return

        # 5 — SL y TP (algo orders, closePosition) sobre el precio real de fill
        tick     = filters['tick_size']
        sl_price = self._round_tick(entry_price * (1 + sl_pct / 100), tick)
        tp_price = self._round_tick(entry_price * (1 - tp_pct / 100), tick)
        exit_common = dict(
            algoType='CONDITIONAL', symbol=symbol, side='BUY',
            closePosition='true', workingType='MARK_PRICE',
        )

        # SL primero: es el que no puede faltar.
        try:
            sl_resp = fc.futures_create_algo_order(type='STOP_MARKET', triggerPrice=str(sl_price), **exit_common)
        except BinanceAPIException as e:
            logger.error(f"Error colocando SL de {symbol}: {e} — cerrando posición a mercado")
            try:
                fc.futures_create_order(
                    symbol=symbol, side='BUY', type='MARKET',
                    quantity=f"{filled_qty:.{self._precision_from_step(step)}f}", reduceOnly='true',
                )
                await self.report(
                    f"🚨 SHORT {symbol} (Futures {mode}): no se pudo colocar el SL ({e}). "
                    f"Posición cerrada a mercado."
                )
            except BinanceAPIException as e2:
                await self.report(
                    f"🚨🚨 SHORT {symbol} (Futures {mode}) SIN STOP: falló el SL ({e}) "
                    f"y también el cierre ({e2}). Cerrar a mano YA."
                )
            return

        try:
            tp_resp = fc.futures_create_algo_order(type='TAKE_PROFIT_MARKET', triggerPrice=str(tp_price), **exit_common)
            tp_line = f"TP: ${tp_price:,.6g} (-{tp_pct}%) | ID {tp_resp.get('algoId', '?')}"
        except BinanceAPIException as e:
            logger.error(f"Error colocando TP de {symbol}: {e}")
            tp_line = f"⚠️ TP no colocado ({e}) — el SL sí está activo"

        await self.report(
            f"🎯 Salidas colocadas (Futures {mode})\n"
            f"  SL: ${sl_price:,.6g} (+{sl_pct}%) | ID {sl_resp.get('algoId', '?')}\n"
            f"  {tp_line}"
        )

    # ── Reporte ───────────────────────────────────────────────────────────────
    async def report(self, message):
        logger.info(f"Reporte: {message}")
        if self.notify_fn:
            await self.notify_fn(message)