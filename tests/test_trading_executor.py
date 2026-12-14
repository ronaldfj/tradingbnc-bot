import asyncio
from unittest.mock import MagicMock

import pytest

import trading_executor
from trading_executor import TradingExecutor

SYMBOL = "BTCUSDT"

LOT_SIZE_FILTERS = {
    "filters": [
        {"filterType": "LOT_SIZE", "stepSize": "0.00001", "minQty": "0.00001"},
        {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
        {"filterType": "MIN_NOTIONAL", "minNotional": "5.0"},
    ]
}


def make_executor(fake_client):
    executor = TradingExecutor(order_queue=asyncio.Queue())
    executor.client = fake_client
    executor.report = MagicMock(side_effect=_async_noop)
    return executor


async def _async_noop(*args, **kwargs):
    return None


def make_order(side="BUY"):
    return {"symbol": SYMBOL, "side": side, "tp_percent": 4.0, "sl_percent": 2.0}


@pytest.mark.asyncio
async def test_buy_blocked_when_usdt_balance_insufficient():
    client = MagicMock()
    client.get_symbol_ticker.return_value = {"price": "20000.0"}  # cost ~= 10 USDT
    client.get_symbol_info.return_value = LOT_SIZE_FILTERS
    client.get_account.return_value = {
        "balances": [{"asset": "USDT", "free": "1.0"}]  # menos de lo necesario
    }

    executor = make_executor(client)
    await executor.execute_order(make_order("BUY"))

    client.order_market_buy.assert_not_called()
    assert any(
        "Saldo insuficiente" in call.args[0] for call in executor.report.call_args_list
    )


@pytest.mark.asyncio
async def test_sell_blocked_when_base_asset_balance_insufficient(monkeypatch):
    # Ruta Spot para SELL (con FUTURES_SHORTS apagado)
    monkeypatch.setattr(trading_executor, "FUTURES_SHORTS", False)
    client = MagicMock()
    client.get_symbol_ticker.return_value = {"price": "20000.0"}
    client.get_symbol_info.return_value = LOT_SIZE_FILTERS
    client.get_account.return_value = {
        "balances": [{"asset": "BTC", "free": "0.0001"}]  # menos que la qty calculada
    }

    executor = make_executor(client)
    await executor.execute_order(make_order("SELL"))

    client.order_market_sell.assert_not_called()
    assert any(
        "Saldo insuficiente" in call.args[0] for call in executor.report.call_args_list
    )


@pytest.mark.asyncio
async def test_buy_proceeds_when_balance_is_sufficient():
    client = MagicMock()
    client.get_symbol_ticker.return_value = {"price": "20000.0"}
    client.get_symbol_info.return_value = LOT_SIZE_FILTERS
    client.get_account.side_effect = [
        {"balances": [{"asset": "USDT", "free": "1000.0"}]},  # chequeo previo
        {"balances": [{"asset": "BTC", "free": "0.0005"}]},   # saldo post-compra
    ]
    client.order_market_buy.return_value = {
        "orderId": 1,
        "status": "FILLED",
        "fills": [{"price": "20000.0", "qty": "0.0005", "commission": "0", "commissionAsset": "BTC"}],
    }
    client._post.return_value = {"orderListId": 1, "listStatusType": "EXEC_STARTED", "orders": []}

    executor = make_executor(client)
    await executor.execute_order(make_order("BUY"))

    client.order_market_buy.assert_called_once()


@pytest.mark.asyncio
async def test_balance_check_error_does_not_block_order():
    from binance.exceptions import BinanceAPIException

    client = MagicMock()
    client.get_symbol_ticker.return_value = {"price": "20000.0"}
    client.get_symbol_info.return_value = LOT_SIZE_FILTERS
    client.get_account.side_effect = BinanceAPIException(MagicMock(status_code=500, text="{}"), 500, "{}")
    client.order_market_buy.return_value = {
        "orderId": 1,
        "status": "FILLED",
        "fills": [{"price": "20000.0", "qty": "0.0005", "commission": "0", "commissionAsset": "BTC"}],
    }
    client._post.return_value = {"orderListId": 1, "listStatusType": "EXEC_STARTED", "orders": []}

    executor = make_executor(client)
    await executor.execute_order(make_order("BUY"))

    client.order_market_buy.assert_called_once()


@pytest.mark.asyncio
async def test_order_blocked_when_below_min_qty():
    client = MagicMock()
    # Precio altísimo -> qty calculada redondea a 0, por debajo de minQty=0.00001
    client.get_symbol_ticker.return_value = {"price": "50000000.0"}
    client.get_symbol_info.return_value = LOT_SIZE_FILTERS

    executor = make_executor(client)
    await executor.execute_order(make_order("BUY"))

    client.order_market_buy.assert_not_called()
    assert any(
        "Sizing fallido" in call.args[0] for call in executor.report.call_args_list
    )


@pytest.mark.asyncio
async def test_order_blocked_when_below_min_notional():
    client = MagicMock()
    client.get_symbol_ticker.return_value = {"price": "20000.0"}  # cost ~= 10 USDT
    client.get_symbol_info.return_value = {
        "filters": [
            {"filterType": "LOT_SIZE", "stepSize": "0.00001", "minQty": "0.00001"},
            {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
            {"filterType": "MIN_NOTIONAL", "minNotional": "50.0"},  # > costo de la orden
        ]
    }

    executor = make_executor(client)
    await executor.execute_order(make_order("BUY"))

    client.order_market_buy.assert_not_called()
    assert any(
        "Notional insuficiente" in call.args[0] for call in executor.report.call_args_list
    )


@pytest.mark.asyncio
async def test_full_success_flow_reports_entry_and_oco():
    client = MagicMock()
    client.get_symbol_ticker.return_value = {"price": "20000.0"}
    client.get_symbol_info.return_value = LOT_SIZE_FILTERS
    client.get_account.side_effect = [
        {"balances": [{"asset": "USDT", "free": "1000.0"}]},
        {"balances": [{"asset": "BTC", "free": "0.0005"}]},
    ]
    client.order_market_buy.return_value = {
        "orderId": 1,
        "status": "FILLED",
        "fills": [{"price": "20000.0", "qty": "0.0005", "commission": "0", "commissionAsset": "BTC"}],
    }
    client._post.return_value = {
        "orderListId": 42,
        "listStatusType": "EXEC_STARTED",
        "orders": [{"orderId": 101}, {"orderId": 102}],
    }

    executor = make_executor(client)
    await executor.execute_order(make_order("BUY"))

    reports = [call.args[0] for call in executor.report.call_args_list]
    assert any("Entrada ejecutada" in r for r in reports)
    assert any("OCO colocado" in r and "42" in r for r in reports)


@pytest.mark.asyncio
async def test_oco_failure_is_reported_after_successful_entry():
    from binance.exceptions import BinanceAPIException

    client = MagicMock()
    client.get_symbol_ticker.return_value = {"price": "20000.0"}
    client.get_symbol_info.return_value = LOT_SIZE_FILTERS
    client.get_account.side_effect = [
        {"balances": [{"asset": "USDT", "free": "1000.0"}]},
        {"balances": [{"asset": "BTC", "free": "0.0005"}]},
    ]
    client.order_market_buy.return_value = {
        "orderId": 1,
        "status": "FILLED",
        "fills": [{"price": "20000.0", "qty": "0.0005", "commission": "0", "commissionAsset": "BTC"}],
    }
    client._post.side_effect = BinanceAPIException(MagicMock(status_code=400, text="{}"), 400, "{}")

    executor = make_executor(client)
    await executor.execute_order(make_order("BUY"))

    client.order_market_buy.assert_called_once()
    reports = [call.args[0] for call in executor.report.call_args_list]
    assert any("error en OCO" in r for r in reports)


@pytest.mark.asyncio
async def test_start_loop_survives_unexpected_exception_in_one_order():
    # Una excepción no relacionada con Binance (p. ej. un KeyError por una orden
    # mal formada, o un error de red) no debe tumbar el loop de start().
    client = MagicMock()
    client.get_symbol_ticker.side_effect = RuntimeError("network blew up")

    executor = make_executor(client)
    await executor.order_queue.put(make_order("BUY"))

    with pytest.raises(asyncio.TimeoutError):
        # start() es un while True; si sigue vivo tras la orden fallida, se queda
        # esperando la próxima y el wait_for expira en vez de propagar el error.
        await asyncio.wait_for(executor.start(), timeout=0.1)

    assert any(
        "Error inesperado" in call.args[0] for call in executor.report.call_args_list
    )


# ── Futures USDT-M (SHORT) ───────────────────────────────────────────────────

FUT_SYMBOL = "SOLUSDT"
FUT_EXCHANGE_INFO = {
    "symbols": [{
        "symbol": FUT_SYMBOL,
        "filters": [
            {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
            {"filterType": "LOT_SIZE", "stepSize": "0.01", "minQty": "0.01", "maxQty": "1000000"},
            {"filterType": "MARKET_LOT_SIZE", "stepSize": "0.01", "minQty": "0.01", "maxQty": "5000"},
            {"filterType": "MIN_NOTIONAL", "notional": "5"},
        ],
    }]
}


def make_futures_client(available="10000", position_amt="0"):
    fc = MagicMock()
    fc.futures_symbol_ticker.return_value = {"price": "57.00"}
    fc.futures_exchange_info.return_value = FUT_EXCHANGE_INFO
    fc.futures_position_information.return_value = [{"positionAmt": position_amt}]
    fc.futures_account_balance.return_value = [{"asset": "USDT", "availableBalance": available}]
    fc.futures_create_order.return_value = {
        "orderId": 7, "status": "FILLED", "avgPrice": "57.00", "executedQty": "10.00",
    }
    fc.futures_create_algo_order.side_effect = [{"algoId": 1001}, {"algoId": 1002}]
    return fc


def make_futures_executor(fc, spot_client=None):
    executor = make_executor(spot_client or MagicMock())
    executor.futures_client = fc
    return executor


def make_short(quantity=10.0):
    return {"symbol": FUT_SYMBOL, "side": "SELL", "quantity": quantity,
            "tp_percent": 3.0, "sl_percent": 2.0}


@pytest.mark.asyncio
async def test_short_goes_to_futures_not_spot():
    spot = MagicMock()
    fc = make_futures_client()
    executor = make_futures_executor(fc, spot)
    await executor.execute_order(make_short())

    spot.order_market_sell.assert_not_called()
    spot.get_account.assert_not_called()
    fc.futures_create_order.assert_called_once()
    kwargs = fc.futures_create_order.call_args.kwargs
    assert kwargs["side"] == "SELL" and kwargs["type"] == "MARKET"
    assert kwargs["quantity"] == "10.00"  # qty de la señal (riesgo), no TRADE_SIZE_USD


@pytest.mark.asyncio
async def test_short_places_sl_and_tp_on_fill_price():
    fc = make_futures_client()
    executor = make_futures_executor(fc)
    await executor.execute_order(make_short())

    calls = [c.kwargs for c in fc.futures_create_algo_order.call_args_list]
    sl = next(c for c in calls if c["type"] == "STOP_MARKET")
    tp = next(c for c in calls if c["type"] == "TAKE_PROFIT_MARKET")
    assert sl["side"] == tp["side"] == "BUY"
    assert sl["closePosition"] == tp["closePosition"] == "true"
    assert float(sl["triggerPrice"]) == pytest.approx(58.14)  # 57 × 1.02
    assert float(tp["triggerPrice"]) == pytest.approx(55.29)  # 57 × 0.97
    # El SL se coloca antes que el TP
    assert calls[0]["type"] == "STOP_MARKET"
    reports = [c.args[0] for c in executor.report.call_args_list]
    assert any("SHORT ejecutado" in r for r in reports)
    assert any("Salidas colocadas" in r for r in reports)


@pytest.mark.asyncio
async def test_short_notional_capped(monkeypatch):
    monkeypatch.setattr(trading_executor, "FUTURES_MAX_NOTIONAL_USD", 570.0)
    fc = make_futures_client()
    executor = make_futures_executor(fc)
    await executor.execute_order(make_short(quantity=100.0))  # $5,700 de notional

    assert fc.futures_create_order.call_args.kwargs["quantity"] == "10.00"


@pytest.mark.asyncio
async def test_short_blocked_when_margin_insufficient():
    fc = make_futures_client(available="50")  # necesita $570 a 1x
    executor = make_futures_executor(fc)
    await executor.execute_order(make_short())

    fc.futures_create_order.assert_not_called()
    assert any("Margen insuficiente" in c.args[0] for c in executor.report.call_args_list)


@pytest.mark.asyncio
async def test_short_blocked_when_position_already_open():
    fc = make_futures_client(position_amt="-10.0")
    executor = make_futures_executor(fc)
    await executor.execute_order(make_short())

    fc.futures_create_order.assert_not_called()
    assert any("Ya hay una posición abierta" in c.args[0] for c in executor.report.call_args_list)


@pytest.mark.asyncio
async def test_short_closed_at_market_if_sl_fails():
    from binance.exceptions import BinanceAPIException

    fc = make_futures_client()
    fc.futures_create_algo_order.side_effect = BinanceAPIException(MagicMock(status_code=400, text="{}"), 400, "{}")
    executor = make_futures_executor(fc)
    await executor.execute_order(make_short())

    assert fc.futures_create_order.call_count == 2
    close = fc.futures_create_order.call_args_list[1].kwargs
    assert close["side"] == "BUY" and close["reduceOnly"] == "true"
    assert any("Posición cerrada a mercado" in c.args[0] for c in executor.report.call_args_list)


@pytest.mark.asyncio
async def test_short_sizing_blocked_below_min_notional():
    fc = make_futures_client()
    executor = make_futures_executor(fc)
    await executor.execute_order(make_short(quantity=0.05))  # $2.85 < $5

    fc.futures_create_order.assert_not_called()
    assert any("Sizing fallido" in c.args[0] for c in executor.report.call_args_list)


# ── Claves de Spot: testnet separado ─────────────────────────────────────────

def _set_keys(monkeypatch, testnet, spot_testnet=("tk", "ts")):
    monkeypatch.setattr(trading_executor, "TESTNET", testnet)
    monkeypatch.setattr(trading_executor, "API_KEY", "real_k")
    monkeypatch.setattr(trading_executor, "API_SECRET", "real_s")
    monkeypatch.setattr(trading_executor, "SPOT_TESTNET_API_KEY", spot_testnet[0])
    monkeypatch.setattr(trading_executor, "SPOT_TESTNET_API_SECRET", spot_testnet[1])


def test_spot_testnet_uses_separate_keys(monkeypatch):
    _set_keys(monkeypatch, testnet=True)
    assert trading_executor.spot_credentials() == ("tk", "ts")


def test_spot_real_ignores_testnet_keys(monkeypatch):
    _set_keys(monkeypatch, testnet=False)
    assert trading_executor.spot_credentials() == ("real_k", "real_s")


def test_spot_testnet_falls_back_to_main_keys(monkeypatch):
    _set_keys(monkeypatch, testnet=True, spot_testnet=(None, None))
    assert trading_executor.spot_credentials() == ("real_k", "real_s")


def test_executor_builds_spot_client_with_testnet_keys(monkeypatch):
    _set_keys(monkeypatch, testnet=True)
    calls = []
    monkeypatch.setattr(trading_executor, "Client", lambda *a, **k: calls.append((a, k)) or MagicMock())
    TradingExecutor(order_queue=asyncio.Queue())
    assert calls[0] == (("tk", "ts"), {"testnet": True})
