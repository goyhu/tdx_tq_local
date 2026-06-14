import asyncio
import json
import warnings
from typing import Any

import aiohttp


class TdxClient:
  """通达信 JSON-RPC 异步客户端，通过 aiohttp 连接本地 TDX 插件服务"""

  _URL = "http://127.0.0.1:17709/"
  _MAX_PER_REQUEST = 100      # 单次请求最大股票数（服务端限制，除 price_volume 外均 100）
  _MAX_KLINE_POINTS = 24000   # K 线单请求最大数据点
  _MIN_CHUNK_SIZE = 100        # 超过此数才分块并发
  _POOL_SIZE = 10              # 连接池 / 并发上限
  _TIMEOUT = 30

  def __init__(self):
    self._call_id = 0
    self._session: aiohttp.ClientSession | None = None

  async def __aenter__(self):
    await self.start()
    return self

  async def __aexit__(self, *args):
    await self.close()

  async def start(self):
    """初始化 aiohttp 会话，连接数限制 = _POOL_SIZE"""
    self._session = aiohttp.ClientSession(
      connector=aiohttp.TCPConnector(limit=self._POOL_SIZE, force_close=False),
      headers={"Content-Type": "application/json; charset=utf-8"},
    )

  async def close(self):
    """关闭 aiohttp 会话"""
    if self._session:
      await self._session.close()
      self._session = None

  # ------------------------------------------------------------------
  # 核心 RPC
  # ------------------------------------------------------------------

  async def _rpc(self, method: str, params: dict, timeout: int | None = None) -> Any:
    """发送 JSON-RPC 请求，解码响应（UTF-8 → GBK fallback），检查 ErrorId"""
    self._call_id += 1
    payload = {"id": self._call_id, "method": method, "params": params}
    to = aiohttp.ClientTimeout(total=timeout or self._TIMEOUT)
    async with self._session.post(self._URL, json=payload, timeout=to) as resp:
      raw = await resp.read()
    try:
      data = json.loads(raw.decode("utf-8"))
    except UnicodeDecodeError:
      data = json.loads(raw.decode("gbk"))
    if "error" in data:
      raise RuntimeError(f"TDX error: {data['error']}")
    r = data.get("result", {})
    eid = str(r.get("ErrorId", "0"))
    if eid != "0":
      raise RuntimeError(f"TDX error ({eid}): {r.get('Error', 'unknown')}")
    return r.get("Value") if "Value" in r else r

  async def _batch(self, method: str, params: dict, timeout: int | None = None,
                   max_per_request: int | None = None) -> Any:
    """列表超 _MIN_CHUNK_SIZE(100) 时自动分块并发，连接池限制并发数

    max_per_request: 覆盖 _MAX_PER_REQUEST（默认 100，匹配服务端上限）
    """
    bk = next((k for k, v in params.items() if isinstance(v, list) and len(v) > self._MIN_CHUNK_SIZE), None)
    if bk is None:
      return await self._rpc(method, params, timeout)
    total = len(params[bk])
    mpr = max_per_request or self._MAX_PER_REQUEST
    chunk_size = min(mpr, max(self._MIN_CHUNK_SIZE, -(-total // self._POOL_SIZE)))
    chunks = [params[bk][i:i + chunk_size] for i in range(0, total, chunk_size)]
    if len(chunks) <= 1:
      return await self._rpc(method, params, timeout)
    results = await asyncio.gather(
      *(self._rpc(method, {**params, bk: c}, timeout) for c in chunks),
      return_exceptions=True,
    )
    merged = {}
    errors = []
    for r in results:
      if isinstance(r, Exception):
        errors.append(r)
      elif isinstance(r, dict):
        merged.update(r)
    if errors:
      if not merged:
        raise errors[0]
      warnings.warn(f"{method}: {len(errors)}/{len(chunks)} chunks failed, data may be incomplete")
    return merged

  # ------------------------------------------------------------------
  # 辅助
  # ------------------------------------------------------------------

  async def available(self) -> bool:
    """探测 TDX 插件服务是否可用（超时 3s）"""
    try:
      await self._rpc("get_stock_list", {"market": "0", "list_type": 0}, timeout=3)
      return True
    except Exception:
      return False

  # ------------------------------------------------------------------
  # 行情类
  # ------------------------------------------------------------------

  async def get_snapshot(self, stock_code: str, field_list: list | None = None) -> dict | None:
    """获取单只股票实时快照（五档盘口、现价、涨跌幅、成交量等）"""
    return await self._rpc("get_market_snapshot", {"stock_code": stock_code, "field_list": field_list or []})

  async def get_kline(self, stock_list: list, period: str = "1d", count: int = 200,
                      start_time: str = "", end_time: str = "",
                      dividend_type: str = "front") -> Any:
    """获取 K 线数据，支持多只股票

    自动按 count 动态分块（~24000 数据点上限），并发补齐。
    period: 1m/5m/15m/30m/1h/1d/1w/1mon/1q/1y
    dividend_type: none 不复权 / front 前复权 / back 后复权
    """
    params = {"stock_list": stock_list, "period": period, "count": count, "dividend_type": dividend_type}
    if start_time: params["start_time"] = start_time
    if end_time: params["end_time"] = end_time
    max_per = min(self._MAX_PER_REQUEST, max(1, self._MAX_KLINE_POINTS // count))
    return await self._batch("get_market_data", params, max_per_request=max_per)

  async def fetch_kline(self, code: str, **kwargs) -> dict | None:
    """获取单只 K 线（简化版），返回 {timestamps, open, high, low, close, volume, amount}"""
    raw = await self.get_kline(stock_list=[code], **kwargs)
    return self._extract(raw, code)

  async def fetch_kline_batch(self, codes: list, **kwargs) -> dict:
    """获取多只 K 线（简化版），返回 {code: {timestamps, open, ...}}"""
    raw = await self.get_kline(stock_list=codes, **kwargs)
    return {c: r for c in codes if (r := self._extract(raw, c))}

  @staticmethod
  def _extract(raw: Any, code: str) -> dict | None:
    """从 get_kline 原始响应中提取单只简化 K 线"""
    if not isinstance(raw, dict):
      return None
    d = raw.get(code)
    if not isinstance(d, dict) or str(d.get("ErrorId", "0")) != "0":
      return None
    dates = d.get("Date")
    if not dates or not isinstance(dates, list) or len(dates) == 0:
      return None
    r = {"timestamps": [int(t) for t in dates]}
    for sk, dk in [("Open", "open"), ("High", "high"), ("Low", "low"),
                    ("Close", "close"), ("Volume", "volume"), ("Amount", "amount")]:
      v = d.get(sk)
      if isinstance(v, list) and v:
        r[dk] = [float(x) for x in v]
    return r if len(r) > 1 else None

  async def get_price_volume(self, stock_list: list) -> dict:
    """批量获取股票最新价和成交量 {code: {LastClose, Now, Volume}}"""
    return await self._batch("get_pricevol", {"stock_list": stock_list})

  async def get_more_info(self, stock_code: str, field_list: list | None = None) -> dict | None:
    """获取更多实时行情（换手率/量比/总市值/PE/PB/52周高/低等 60+ 字段）"""
    return await self._rpc("get_more_info", {"stock_code": stock_code, "field_list": field_list or []})

  # ------------------------------------------------------------------
  # 基础信息
  # ------------------------------------------------------------------

  async def get_stock_info(self, stock_code: str, field_list: list | None = None) -> dict | None:
    """获取股票基本信息（流通股本/总股本/财务指标/行业分类等）"""
    return await self._rpc("get_stock_info", {"stock_code": stock_code, "field_list": field_list or []})

  async def get_stock_list(self, list_type: int = 0, list_with_name: bool = False) -> list:
    """获取系统分类股票列表。list_type: 5=全部A股 50=沪深A股 51=科创板 52=北交所 23=沪深300"""
    return await self._rpc("get_stock_list", {"market": str(list_type), "list_type": 1 if list_with_name else 0})

  async def get_trading_dates(self, market: str = "SH", start_time: str = "",
                              end_time: str = "", count: int = -1) -> list:
    """获取指定时间段的交易日列表。market: SH/SZ/BJ"""
    params = {"market": market}
    if start_time: params["start_time"] = start_time
    if end_time: params["end_time"] = end_time
    if count > 0: params["count"] = count
    return await self._rpc("get_trading_dates", params)

  async def get_trading_calendar(self, market: str, start_time: str = "", end_time: str = "") -> list:
    """获取交易日历（含休市标记）。market: SH/SZ/BJ"""
    params = {"market": market}
    if start_time: params["start_time"] = start_time
    if end_time: params["end_time"] = end_time
    return await self._rpc("get_trading_calendar", params)

  async def get_relation(self, stock_code: str) -> list:
    """获取股票所属板块分类（行业/概念/风格/地区）"""
    return await self._rpc("get_relation", {"stock_code": stock_code})

  async def get_divid_factors(self, stock_code: str, start_time: str = "", end_time: str = "") -> Any:
    """获取除权除息数据（分红/送股/配股）"""
    params = {"stock_code": stock_code}
    if start_time: params["start_time"] = start_time
    if end_time: params["end_time"] = end_time
    return await self._rpc("get_divid_factors", params)

  async def match_stock(self, key_word: str) -> list:
    """模糊搜索股票（代码/拼音/名称）"""
    return await self._rpc("get_match_stkinfo", {"key_word": key_word})

  # ------------------------------------------------------------------
  # 板块管理
  # ------------------------------------------------------------------

  async def get_sector_list(self, list_with_name: bool = False) -> list:
    """获取 A 股所有板块代码列表（行业/概念/风格/地区）"""
    return await self._rpc("get_sector_list", {"list_type": 1 if list_with_name else 0})

  async def get_user_sectors(self) -> list:
    """获取通达信自定义板块列表"""
    return await self._rpc("get_user_sector", {})

  async def get_sector_stocks(self, block_code: str, block_type: int = 0, list_with_name: bool = False) -> list:
    """获取板块成份股。block_type: 0=标准板块 1=自定义板块"""
    return await self._rpc("get_stock_list_in_sector", {
      "block_code": block_code, "block_type": block_type,
      "list_type": 1 if list_with_name else 0,
    })

  async def create_sector(self, block_code: str, block_name: str) -> Any:
    """创建自定义板块"""
    return await self._rpc("create_sector", {"block_code": block_code, "block_name": block_name})

  async def delete_sector(self, block_code: str) -> Any:
    """删除自定义板块"""
    return await self._rpc("delete_sector", {"block_code": block_code})

  async def rename_sector(self, block_code: str, block_name: str) -> Any:
    """重命名自定义板块"""
    return await self._rpc("rename_sector", {"block_code": block_code, "block_name": block_name})

  async def clear_sector(self, block_code: str) -> Any:
    """清空自定义板块内所有股票"""
    return await self._rpc("clear_sector", {"block_code": block_code})

  async def send_user_block(self, block_code: str, stocks: list, show: bool = False) -> Any:
    """向自定义板块追加股票。show=True 则在通达信界面显示"""
    return await self._rpc("send_user_block", {"block_code": block_code, "stocks": stocks, "show": show})

  # ------------------------------------------------------------------
  # 财务 & 专业数据
  # ------------------------------------------------------------------

  async def get_financial_data(self, stock_list: list, field_list: list,
                               start_time: str = "", end_time: str = "",
                               report_type: str = "report_time") -> Any:
    """获取专业财务数据（需先下载专业财务数据）

    字段示例: FN001=基本每股收益 FN002=净利润 FN010=营业收入
    """
    params = {"stock_list": stock_list, "table_list": field_list, "start_time": start_time, "end_time": end_time}
    if report_type: params["report_type"] = report_type
    return self._fmt_fin(await self._batch("get_financial_data", params))

  async def get_financial_data_latest(self, stock_list: list, field_list: list) -> dict:
    """获取最新一期财务数据（自动分块补齐）"""
    return await self._batch("get_financial_data_by_date", {
      "stock_list": stock_list, "table_list": field_list, "year": 0, "mmdd": 0,
    })

  async def get_financial_data_by_date(self, stock_list: list, field_list: list,
                                       year: int = 0, mmdd: int = 0) -> Any:
    """按报告期获取财务数据（例: year=2023, mmdd=1231 表示 2023 年报）"""
    return await self._batch("get_financial_data_by_date", {
      "stock_list": stock_list, "table_list": field_list, "year": year, "mmdd": mmdd,
    })

  async def get_gpjy_value(self, stock_list: list, field_list: list,
                           start_time: str = "", end_time: str = "") -> dict:
    """获取个股经营数据（GP01=股东户数 GP06=融资融券余额）"""
    return await self._batch("get_gpjy_value", {
      "stock_list": stock_list, "table_list": field_list,
      "start_time": start_time, "end_time": end_time,
    })

  async def get_gpjy_value_by_date(self, stock_list: list, field_list: list,
                                   year: int = 0, mmdd: int = 0) -> dict:
    """按日期获取个股经营数据"""
    return await self._batch("get_gpjy_value_by_date", {
      "stock_list": stock_list, "table_list": field_list, "year": year, "mmdd": mmdd,
    })

  async def get_bkjy_value(self, stock_list: list, field_list: list,
                           start_time: str = "", end_time: str = "") -> dict:
    """获取板块经营数据（BK05=板块市盈率 BK06=板块市净率）"""
    return await self._batch("get_bkjy_value", {
      "stock_list": stock_list, "table_list": field_list,
      "start_time": start_time, "end_time": end_time,
    })

  async def get_bkjy_value_by_date(self, stock_list: list, field_list: list,
                                   year: int = 0, mmdd: int = 0) -> dict:
    """按日期获取板块经营数据"""
    return await self._batch("get_bkjy_value_by_date", {
      "stock_list": stock_list, "table_list": field_list, "year": year, "mmdd": mmdd,
    })

  async def get_scjy_value(self, field_list: list,
                           start_time: str = "", end_time: str = "") -> dict:
    """获取市场经营数据（SC01=沪深总市值 SC02=沪深流通市值）"""
    return await self._rpc("get_scjy_value", {
      "table_list": field_list,
      "start_time": start_time, "end_time": end_time,
    })

  async def get_scjy_value_by_date(self, field_list: list, year: int = 0, mmdd: int = 0) -> dict:
    """按日期获取市场经营数据"""
    return await self._rpc("get_scjy_value_by_date", {
      "table_list": field_list, "year": year, "mmdd": mmdd,
    })

  async def get_gp_one_data(self, stock_list: list, field_list: list) -> dict:
    """获取单一数值指标（GO01=年度净利润 GO02=资产负债率等）"""
    return await self._batch("get_gp_one_data", {
      "stock_list": stock_list, "table_list": field_list,
    })

  @staticmethod
  def _fmt_fin(raw: Any) -> dict:
    """格式化财务数据：将 tag_time 和字段值对齐为 {code: {field: {period: value}}}"""
    if not isinstance(raw, dict):
      return raw
    out = {}
    for code, entry in raw.items():
      if not isinstance(entry, dict):
        out[code] = entry
        continue
      tt = entry.pop("tag_time", [])
      entry.pop("announce_time", None)
      if not tt:
        out[code] = entry
        continue
      out[code] = {
        f: {str(tt[i]): v[i] for i in range(min(len(tt), len(v)))} if isinstance(v, list) else v
        for f, v in entry.items()
      }
    return out

  # ------------------------------------------------------------------
  # 股本 / 可转债 / IPO / ETF
  # ------------------------------------------------------------------

  async def get_gb_info(self, stock_code: str, date_list: list | None = None, count: int = 1) -> Any:
    """获取指定日期股本信息（流通股本/总股本）"""
    return await self._rpc("get_gb_info", {
      "stock_code": stock_code, "date_list": date_list or [], "count": count,
    })

  async def get_gb_info_by_date(self, stock_code: str, start_date: str = "", end_date: str = "") -> Any:
    """获取日期范围内每日股本变化"""
    return await self._rpc("get_gb_info_by_date", {
      "stock_code": stock_code, "start_date": start_date, "end_date": end_date, "gb_type": 1,
    })

  async def get_kzz_info(self, stock_code: str, field_list: list | None = None) -> Any:
    """获取可转债信息"""
    return await self._rpc("get_kzz_info", {"stock_code": stock_code, "field_list": field_list or []})

  async def get_ipo_info(self, ipo_type: int = 0, ipo_date: int = 0) -> Any:
    """获取新股申购/IPO 信息"""
    return await self._rpc("get_ipo_info", {"ipo_type": ipo_type, "ipo_date": ipo_date})

  async def get_trackzs_etf_info(self, zs_code: str) -> Any:
    """获取跟踪指数的 ETF 列表（如 000300.SH 跟踪沪深 300 的 ETF）"""
    return await self._rpc("get_trackzs_etf_info", {"zs_code": zs_code})

  # ------------------------------------------------------------------
  # 刷新 / 下载
  # ------------------------------------------------------------------

  async def refresh_cache(self, market: str = "AG", force: bool = False) -> Any:
    """刷新行情缓存。market: SH/SZ/BJ/AG（全部）"""
    return await self._rpc("refresh_cache", {"market": market, "force": force})

  async def refresh_kline(self, stock_list: list, period: str = "1d") -> Any:
    """刷新 K 线缓存"""
    return await self._batch("refresh_kline", {"stock_list": stock_list, "period": period})

  async def download_file(self, stock_code: str = "", down_time: str = "", down_type: int = 1) -> Any:
    """下载数据文件（十大股东/ETF 申赎等）。down_time 格式 YYYYMMDDHHMMSS"""
    params = {"stock_code": stock_code, "down_time": down_time, "down_type": down_type}
    return await self._rpc("download_file", params)

  # ------------------------------------------------------------------
  # 交互
  # ------------------------------------------------------------------

  async def send_message(self, msg_str: str) -> Any:
    """向通达信主程序发送消息"""
    return await self._rpc("send_message", {"msg_str": msg_str})

  async def send_file(self, file_path: str) -> Any:
    """发送文件到通达信主程序"""
    return await self._rpc("send_file", {"file_path": file_path})

  async def send_warn(self, stock_list: list, time_list: list | None = None,
                      price_list: list | None = None, close_list: list | None = None,
                      volum_list: list | None = None, bs_flag_list: list | None = None,
                      warn_type_list: list | None = None, reason_list: list | None = None,
                      count: int = 1) -> Any:
    """向通达信主程序发送预警/策略信号"""
    return await self._rpc("send_warn", {
      "stock_list": stock_list, "time_list": time_list or [],
      "price_list": price_list or [], "close_list": close_list or [],
      "volum_list": volum_list or [], "bs_flag_list": bs_flag_list or [],
      "warn_type_list": warn_type_list or [], "reason_list": reason_list or [],
      "count": count,
    })

  async def send_bt_data(self, stock_code: str, time_list: list,
                         data_list: list, count: int = 1) -> Any:
    """发送回测/策略 TQ 数据到通达信"""
    return await self._rpc("send_bt_data", {
      "stock_code": stock_code, "time_list": time_list,
      "data_list": data_list, "count": count,
    })

  async def exec_to_tdx(self, url: str = "") -> Any:
    """在通达信内执行 URL/命令"""
    return await self._rpc("exec_to_tdx", {"url": url})

  # ------------------------------------------------------------------
  # 交易账户
  # ------------------------------------------------------------------

  async def stock_account(self, account: str = "", account_type: str = "STOCK") -> int:
    """获取已登录的资金账户 ID（返回 0 表示未登录）"""
    r = await self._rpc("stock_account", {"account": account, "account_type": account_type})
    if isinstance(r, dict):
      return int(r.get("Value", r.get("account_id", 0)))
    try:
      return int(r) if r is not None else 0
    except (ValueError, TypeError):
      return 0

  async def query_stock_asset(self, account_id: int = -1) -> Any:
    """查询账户资金/资产"""
    return await self._rpc("query_stock_asset", {"account_id": account_id})

  async def query_stock_orders(self, account_id: int = -1, stock_code: str = "",
                               cancelable_only: bool = False) -> Any:
    """查询当日委托"""
    return await self._rpc("query_stock_orders", {
      "account_id": account_id, "stock_code": stock_code,
      "cancelable_only": cancelable_only,
    })

  async def query_stock_positions(self, account_id: int = -1) -> Any:
    """查询账户持仓"""
    return await self._rpc("query_stock_positions", {"account_id": account_id})

  async def order_stock(self, account_id: int = -1, stock_code: str = "",
                        order_type: int = 0, order_volume: int = 0,
                        price_type: int = 0, price: float = 0.0,
                        notify: int = 0) -> Any:
    """下单。order_type: 0=买入 1=卖出; price_type: 0=现价 1=限价"""
    return await self._rpc("order_stock", {
      "account_id": account_id, "stock_code": stock_code,
      "order_type": order_type, "order_volume": order_volume,
      "price_type": price_type, "price": price, "notify": notify,
    })

  async def cancel_order_stock(self, account_id: int = -1, stock_code: str = "",
                               order_id: str = "") -> Any:
    """撤单"""
    return await self._rpc("cancel_order_stock", {
      "account_id": account_id, "stock_code": stock_code, "order_id": order_id,
    })

  # ------------------------------------------------------------------
  # 公式系统
  # ------------------------------------------------------------------

  async def formula_set_data(self, stock_code: str, stock_period: str = "1d",
                             stock_data: list | None = None, count: int = 1,
                             dividend_type: int = 0) -> Any:
    """设置公式计算所需的 K 线数据"""
    return await self._rpc("formula_set_data", {
      "stock_code": stock_code, "stock_period": stock_period,
      "stock_data": stock_data or [], "count": count, "dividend_type": dividend_type,
    })

  async def formula_set_data_info(self, stock_code: str, stock_period: str = "1d",
                                  start_time: str = "", end_time: str = "",
                                  count: int = 0, dividend_type: int = 0) -> Any:
    """设置公式计算数据的时间范围"""
    params = {"stock_code": stock_code, "stock_period": stock_period,
              "count": count, "dividend_type": dividend_type}
    if start_time: params["start_time"] = start_time
    if end_time: params["end_time"] = end_time
    return await self._rpc("formula_set_data_info", params)

  async def formula_get_data(self) -> Any:
    """获取公式计算后的数据"""
    return await self._rpc("formula_get_data", {})

  async def tdx_formula(self, formula_type: int = 0, formula_name: str = "",
                        formula_arg: str = "", xsflag: int = -1) -> Any:
    """运行通达信公式。formula_type: 0=指标 1=选股 2=交易"""
    return await self._rpc("tdx_formula", {
      "formula_type": formula_type, "formula_name": formula_name,
      "formula_arg": formula_arg, "xsflag": xsflag,
    })

  async def formula_zb(self, formula_name: str = "", formula_arg: str = "",
                       xsflag: int = -1) -> Any:
    """运行指标公式（formula_type=0 快捷方式）"""
    return await self.tdx_formula(formula_type=0, formula_name=formula_name,
                                  formula_arg=formula_arg, xsflag=xsflag)

  async def formula_xg(self, formula_name: str = "", formula_arg: str = "") -> Any:
    """运行选股公式（formula_type=1 快捷方式）"""
    return await self.tdx_formula(formula_type=1, formula_name=formula_name,
                                  formula_arg=formula_arg)

  async def formula_exp(self, formula_name: str = "", formula_arg: str = "") -> Any:
    """运行交易系统公式（formula_type=2 快捷方式）"""
    return await self.tdx_formula(formula_type=2, formula_name=formula_name,
                                  formula_arg=formula_arg)

  async def formula_process_mul(self, formula_name: str = "", formula_arg: str = "",
                                formula_type: int = 0, return_count: int = 1,
                                return_date: bool = False, xsflag: int = -1,
                                stock_list: list | None = None, stock_period: str = "1d",
                                start_time: str = "", end_time: str = "",
                                count: int = 0, dividend_type: int = 0) -> Any:
    """多股票多周期批量运行公式，返回 {code: {line_name: [values]}}"""
    params = {"formula_name": formula_name, "formula_arg": formula_arg,
              "formula_type": formula_type, "return_count": return_count,
              "return_date": return_date, "stock_list": stock_list or [],
              "stock_period": stock_period, "count": count, "dividend_type": dividend_type}
    if xsflag >= 0: params["xsflag"] = xsflag
    if start_time: params["start_time"] = start_time
    if end_time: params["end_time"] = end_time
    return await self._rpc("formula_process_mul", params)

  async def formula_process_mul_xg(self, formula_name: str = "", formula_arg: str = "",
                                   return_count: int = 1, return_date: bool = False,
                                   stock_list: list | None = None, stock_period: str = "1d",
                                   start_time: str = "", end_time: str = "",
                                   count: int = 0, dividend_type: int = 0) -> Any:
    """多股票运行选股公式（formula_type=1 快捷方式）"""
    return await self.formula_process_mul(
      formula_name=formula_name, formula_arg=formula_arg, formula_type=1,
      return_count=return_count, return_date=return_date, xsflag=-1,
      stock_list=stock_list, stock_period=stock_period,
      start_time=start_time, end_time=end_time,
      count=count, dividend_type=dividend_type,
    )

  async def formula_process_mul_zb(self, formula_name: str = "", formula_arg: str = "",
                                   return_count: int = 1, return_date: bool = False,
                                   xsflag: int = -1, stock_list: list | None = None,
                                   stock_period: str = "1d", start_time: str = "",
                                   end_time: str = "", count: int = 0,
                                   dividend_type: int = 0) -> Any:
    """多股票运行指标公式（formula_type=0 快捷方式）"""
    return await self.formula_process_mul(
      formula_name=formula_name, formula_arg=formula_arg, formula_type=0,
      return_count=return_count, return_date=return_date, xsflag=xsflag,
      stock_list=stock_list, stock_period=stock_period,
      start_time=start_time, end_time=end_time,
      count=count, dividend_type=dividend_type,
    )

  async def formula_process_mul_exp(self, formula_name: str = "", formula_arg: str = "",
                                    return_count: int = 1, return_date: bool = False,
                                    xsflag: int = -1, stock_list: list | None = None,
                                    stock_period: str = "1d", start_time: str = "",
                                    end_time: str = "", count: int = 0,
                                    dividend_type: int = 0) -> Any:
    """多股票运行交易系统公式（formula_type=2 快捷方式）"""
    return await self.formula_process_mul(
      formula_name=formula_name, formula_arg=formula_arg, formula_type=2,
      return_count=return_count, return_date=return_date, xsflag=xsflag,
      stock_list=stock_list, stock_period=stock_period,
      start_time=start_time, end_time=end_time,
      count=count, dividend_type=dividend_type,
    )

  async def formula_get_all(self, formula_type: int = 0) -> Any:
    """获取通达信公式列表。formula_type: 0=指标 1=选股 2=交易"""
    return await self._rpc("formula_get_all", {"formula_type": formula_type})

  async def formula_get_info(self, formula_type: int = 0, formula_code: str = "") -> Any:
    """获取公式详细信息（输出线名称/数量）"""
    return await self._rpc("formula_get_info", {
      "formula_type": formula_type, "formula_code": formula_code,
    })
