"""
TdxClient 使用示例 —— 覆盖全部 69 个公开方法

运行: python demo.py
前提: 通达信已启动且 TdxRpc 插件正常运行 (http://127.0.0.1:17709)

优化说明:
  - 批量 API 自动分块并发（_batch），碎片规避服务端数据点上限 ~24000
  - K 线按 count 动态算每块最大只数（max_per_request = min(100, 24000//count)）
  - 默认 count=200，避免超过服务端单请求数据点上限
  - 单股 API（stock_code）如需大量调用，建议应用层用 asyncio.gather 并发
"""

import asyncio
from tdx_client import TdxClient


async def main():
  async with TdxClient() as c:

    # ===================================================================
    # 辅助
    # ===================================================================

    ok = await c.available()
    """bool → True/False"""

    # ===================================================================
    # 行情类
    # ===================================================================

    snap = await c.get_snapshot("000001.SZ")
    """dict → {买一~五, 卖一~五, 现价, 涨跌幅, 成交量, 成交额, ...}"""

    kline = await c.get_kline(
      stock_list=["000001.SZ", "000002.SZ"],  # 必需
      period="1d",        # 可选: 1m/5m/15m/30m/1h/1d/1w/1mon/1q/1y
      count=200,          # 可选: 默认 200，自动按 24000//count 动态分块
      start_time="",      # 可选: YYYYMMDD
      end_time="",        # 可选: YYYYMMDD
      dividend_type="front",  # 可选: none 不复权 / front 前复权 / back 后复权
    )
    """dict → {股票代码: {Date, Open, High, Low, Close, Volume, Amount, ErrorId}}
    自动分块并发，每块不超过 ~24000 数据点（24000//count 只）"""

    simple = await c.fetch_kline(
      "000001.SZ",
      period="1d",
      count=200,
      dividend_type="front",
    )
    """dict → {timestamps: [int], open/high/low/close/volume/amount: [float]}
    None — 无数据"""

    simple_batch = await c.fetch_kline_batch(
      ["000001.SZ", "000002.SZ"],
      period="1d",
      count=200,
    )
    """dict → {股票代码: {timestamps, open, high, low, close, volume, amount}}"""

    pv = await c.get_price_volume(
      stock_list=["000001.SZ", "000002.SZ"],  # 必需
    )
    """dict → {股票代码: {LastClose, Now, Volume}}
    自动分块并发，chunk_size=100 最优（~25x 加速）"""

    # 单股 API 大批量调用建议：asyncio.gather + Semaphore 并发
    async with TdxClient() as c2:  # 实际可复用 c
      codes = await c2.get_stock_list(list_type=50, list_with_name=False)
      sem = asyncio.Semaphore(10)
      async def get_snap(code):
        async with sem:
          return await c2.get_snapshot(code)
      snaps = await asyncio.gather(*[get_snap(c) for c in codes[:100]])
      """单股 API 并发调用（~6x 加速于串行）"""

    more = await c.get_more_info(
      stock_code="000001.SZ",  # 必需
      field_list=None,         # 可选: 指定字段则只返回这些
    )
    """dict → {BCancel, BetaValue, 换手率, 量比, 总市值, PE, PB, 52周高, 52周低,
    涨停价, 跌停价, ...} (60+ 字段)"""

    # ===================================================================
    # 基础信息
    # ===================================================================

    info = await c.get_stock_info(
      stock_code="000001.SZ",
      field_list=None,
    )
    """dict → {ActiveCapital, BelongHS300, 流通股本, 总股本, 行业分类, ...}"""

    codes = await c.get_stock_list(
      list_type=50,          # 可选: 5=全部A股 50=沪深A股 51=科创板 52=北交所 23=沪深300
      list_with_name=False,  # 可选: True 返回 {Code, Name} 列表
    )
    """list → [股票代码, ...] 或 [{Code, Name}, ...]"""

    dates = await c.get_trading_dates(
      market="SH",        # 必需: SH/SZ/BJ
      start_time="",      # 可选: YYYYMMDD
      end_time="",        # 可选: YYYYMMDD
      count=-1,           # 可选: 返回最近 N 个交易日
    )
    """list → [交易日, ...]"""

    cal = await c.get_trading_calendar(
      market="SH",        # 必需: SH/SZ/BJ
      start_time="",      # 可选: YYYYMMDD
      end_time="",        # 可选: YYYYMMDD
    )
    """list → [交易日, ...]（含休市标记）"""

    rel = await c.get_relation("000001.SZ")
    """list → [{BlockCode, BlockName, BlockType, GPNume}, ...]
    BlockType: 行业/概念/风格/地区"""

    div = await c.get_divid_factors(
      stock_code="000001.SZ",
      start_time="",
      end_time="",
    )
    """Any → 除权除息明细列表"""

    match = await c.match_stock("茅台")
    """list → [{Code, Name}, ...]"""

    # ===================================================================
    # 板块管理
    # ===================================================================

    sectors = await c.get_sector_list(list_with_name=False)
    """list → [板块代码, ...] 或 [{Code, Name}, ...]"""

    user_bk = await c.get_user_sectors()
    """list → [{Code, Name}, ...]"""

    bk_stocks = await c.get_sector_stocks(
      block_code="BK0734",    # 必需: 板块代码
      block_type=0,           # 可选: 0=标准板块 1=自定义板块
      list_with_name=False,
    )
    """list → [股票代码, ...] 或 [{Code, Name}, ...]"""

    r = await c.create_sector(
      block_code="_MYBK",   # 必需
      block_name="我的板块",  # 必需
    )
    """dict → {ErrorId, Msg}"""

    r = await c.delete_sector("_MYBK")
    """dict → {ErrorId, Msg}"""

    r = await c.rename_sector(
      block_code="_MYBK",      # 必需
      block_name="新名字",      # 必需
    )
    """dict → {ErrorId, Msg}"""

    r = await c.clear_sector("_MYBK")
    """dict → {ErrorId, Msg}"""

    r = await c.send_user_block(
      block_code="_MYBK",         # 必需
      stocks=["000001.SZ"],       # 必需
      show=False,                 # 可选: True 则在通达信界面显示
    )
    """dict → {ErrorId, Msg}"""

    # ===================================================================
    # 财务 & 专业数据
    # ===================================================================

    fin = await c.get_financial_data(
      stock_list=["000001.SZ", "000002.SZ"],  # 必需
      field_list=["FN001", "FN002"],          # 必需: FN001=基本每股收益 FN002=净利润
      start_time="20230101",                  # 必需
      end_time="20241231",                    # 必需（服务端要求）
      report_type="report_time",              # 可选: report_time/announce_time
    )
    """dict → {股票代码: {字段: {报告期: 值, ...}, ...}}
    例: {'000001.SZ': {'FN001': {'20230331': '0.65', '20231231': '2.25'}}}"""

    fin_latest = await c.get_financial_data_latest(
      stock_list=["000001.SZ", "000002.SZ"],
      field_list=["FN001"],
    )
    """dict → {股票代码: {字段: 最新值}, ...}
    自动分块补齐（原 _rpc 直发截断到 100 只，已修）"""

    fin_by_date = await c.get_financial_data_by_date(
      stock_list=["000001.SZ", "000002.SZ"],
      field_list=["FN001"],
      year=2023,    # 可选
      mmdd=1231,    # 可选: 1231=年报 0630=中报 0331=一季报 0930=三季报
    )
    """dict → {股票代码: {字段: 值}, ...}"""

    gpjy = await c.get_gpjy_value(
      stock_list=["000001.SZ"],
      field_list=["GP01", "GP06"],  # GP01=股东户数 GP06=融资融券余额
      start_time="",
      end_time="",
    )
    """dict → {股票代码: {字段: [{Date, Value: [值, ...]}, ...]}}"""

    gpjy_d = await c.get_gpjy_value_by_date(
      stock_list=["000001.SZ"],
      field_list=["GP01"],
      year=2023,
      mmdd=1231,
    )
    """dict → {股票代码: {字段: [值1, 值2]}}"""

    bkjy = await c.get_bkjy_value(
      stock_list=["000001.SZ"],
      field_list=["BK05"],  # BK05=板块市盈率 BK06=板块市净率
      start_time="",
      end_time="",
    )
    """dict → 结构同 get_gpjy_value"""

    bkjy_d = await c.get_bkjy_value_by_date(
      stock_list=["000001.SZ"],
      field_list=["BK05"],
      year=2023,
      mmdd=630,
    )
    """dict → 结构同 get_gpjy_value_by_date"""

    scjy = await c.get_scjy_value(
      field_list=["SC01", "SC02"],  # SC01=沪深总市值 SC02=流通市值
      start_time="",
      end_time="",
    )
    """dict → {字段: [{Date, Value: [值, ...]}, ...]}"""

    scjy_d = await c.get_scjy_value_by_date(
      field_list=["SC01"],
      year=2023,
      mmdd=1231,
    )
    """dict → {字段: [值1, 值2]}"""

    gp_one = await c.get_gp_one_data(
      stock_list=["000001.SZ"],
      field_list=["GO01", "GO02"],  # GO01=年度净利润 GO02=资产负债率
    )
    """dict → {股票代码: {字段: 值}}"""

    # ===================================================================
    # 股本 / 可转债 / IPO / ETF
    # ===================================================================

    gb = await c.get_gb_info(
      stock_code="000001.SZ",
      date_list=None,    # 可选: 指定日期列表
      count=1,           # 可选
    )
    """list → [{Date, Ltgb, Zgb}, ...]
    Ltgb=流通股本 Zgb=总股本"""

    gb_d = await c.get_gb_info_by_date(
      stock_code="000001.SZ",
      start_date="",       # 可选: YYYYMMDD
      end_date="20260601", # 可选: YYYYMMDD
    )
    """list → [{Date, Ltgb, Zgb}, ...]"""

    kzz = await c.get_kzz_info(
      stock_code="113021.SH",
      field_list=None,
    )
    """Any → 可转债行情/信息"""

    ipo = await c.get_ipo_info(
      ipo_type=0,     # 可选
      ipo_date=0,     # 可选: YYYYMMDD
    )
    """list → [{Code, Name, SGCode, SGDate, SGPrice, PE_Issue, MaxSG}, ...]
    SG=申购"""

    etf = await c.get_trackzs_etf_info(
      zs_code="000300.SH",  # 必需: 指数代码
    )
    """list → [{Code, Name, NowPrice, PreClose, IOPV, Sz, Zgb}, ...]"""

    # ===================================================================
    # 刷新 / 下载
    # ===================================================================

    r = await c.refresh_cache(
      market="AG",    # 可选: SH/SZ/BJ/AG（全部）
      force=False,    # 可选
    )
    """dict → {ErrorId, Msg}"""

    r = await c.refresh_kline(
      stock_list=["000001.SZ"],  # 必需
      period="1d",               # 可选
    )
    """dict → {ErrorId, Msg}"""

    r = await c.download_file(
      stock_code="000001.SZ",    # 可选
      down_time="20260601000000", # 可选: YYYYMMDDHHMMSS
      down_type=1,               # 可选: 1=十大股东 2=ETF申赎
    )
    """dict → {ErrorId, Msg}"""

    # ===================================================================
    # 交互
    # ===================================================================

    r = await c.send_message("Hello TDX")
    """dict → {ErrorId, Msg}"""

    r = await c.send_file(r"E:\test.txt")
    """dict → {ErrorId, Msg}"""

    r = await c.send_warn(
      stock_list=["000001.SZ"],      # 必需
      time_list=None,                # 可选
      price_list=["10.50"],          # 可选
      close_list=["10.50"],          # 可选
      volum_list=["10000"],          # 可选
      bs_flag_list=None,             # 可选
      warn_type_list=None,           # 可选
      reason_list=None,              # 可选
      count=1,                       # 可选
    )
    """dict → {ErrorId, Msg}"""

    r = await c.send_bt_data(
      stock_code="000001.SZ",       # 必需
      time_list=["20250101"],       # 必需
      data_list=[["100", "200"]],   # 必需
      count=1,                      # 可选
    )
    """dict → {ErrorId, Msg}"""

    r = await c.exec_to_tdx(url="")
    """dict → {ErrorId, Msg}"""

    # ===================================================================
    # 交易账户（需先登录）
    # ===================================================================

    aid = await c.stock_account(
      account="",            # 可选: 资金账号
      account_type="STOCK",  # 可选: STOCK/CREDIT/FUTURE/OPTION
    )
    """int → 账户 ID（0 表示未登录）"""

    if aid > 0:
      asset = await c.query_stock_asset(account_id=aid)
      """Any → 资金/资产信息"""

      orders = await c.query_stock_orders(
        account_id=aid,
        stock_code="",
        cancelable_only=False,
      )
      """Any → 当日委托列表"""

      pos = await c.query_stock_positions(account_id=aid)
      """Any → 持仓列表"""

      oid = await c.order_stock(
        account_id=aid,
        stock_code="000001.SZ",
        order_type=0,        # 0=买入 1=卖出
        order_volume=100,
        price_type=0,        # 0=现价 1=限价
        price=0.0,
        notify=0,
      )
      """Any → 订单 ID"""

      r = await c.cancel_order_stock(
        account_id=aid,
        stock_code="000001.SZ",
        order_id="0",
      )
      """Any → 撤单结果"""

    # ===================================================================
    # 公式系统
    # ===================================================================

    r = await c.formula_set_data(
      stock_code="000001.SZ",    # 必需
      stock_period="1d",         # 可选
      stock_data=None,           # 可选: 自定义 K 线
      count=5,                   # 可选
      dividend_type=0,           # 可选
    )
    """dict → {ErrorId, Msg}"""

    r = await c.formula_set_data_info(
      stock_code="000001.SZ",
      stock_period="1d",
      start_time="",
      end_time="",
      count=5,
      dividend_type=0,
    )
    """dict → {ErrorId, Msg}"""

    data = await c.formula_get_data()
    """list → [{Date, Open, High, Low, Close, Volume, Amount}, ...]"""

    formula = await c.tdx_formula(
      formula_type=0,          # 0=指标 1=选股 2=交易
      formula_name="MACD",
      formula_arg="",
      xsflag=-1,
    )
    """dict → {输出线名: [值, ...], ...}"""

    zb = await c.formula_zb(
      formula_name="MACD",
      formula_arg="",
      xsflag=-1,
    )
    """公式指标输出（type=0 快捷方式）"""

    xg = await c.formula_xg(
      formula_name="MACD买入",
      formula_arg="",
    )
    """选股公式输出（type=1 快捷方式）"""

    exp = await c.formula_exp(
      formula_name="MACD",
      formula_arg="",
    )
    """交易系统输出（type=2 快捷方式）"""

    mul = await c.formula_process_mul(
      formula_name="MACD",
      formula_arg="",
      formula_type=0,
      return_count=1,
      return_date=False,
      xsflag=-1,
      stock_list=["000001.SZ", "000002.SZ"],
      stock_period="1d",
      start_time="",
      end_time="",
      count=5,
      dividend_type=0,
    )
    """dict → {股票代码: {输出线名: [值, ...]}}"""

    mul_xg = await c.formula_process_mul_xg(
      formula_name="MACD买入",
      stock_list=["000001.SZ"],
      count=5,
    )
    """多股票选股输出"""

    mul_zb = await c.formula_process_mul_zb(
      formula_name="MACD",
      stock_list=["000001.SZ"],
      count=5,
    )
    """多股票指标输出"""

    mul_exp = await c.formula_process_mul_exp(
      formula_name="MACD",
      stock_list=["000001.SZ"],
      count=5,
    )
    """多股票交易系统输出"""

    formulas = await c.formula_get_all(
      formula_type=0,  # 0=指标 1=选股 2=交易
    )
    """list → [{acCode, acName, isSys}, ...]"""

    finfo = await c.formula_get_info(
      formula_type=0,
      formula_code="MACD",
    )
    """dict → {Line: [{LineName}, ...], LineNum}"""


if __name__ == "__main__":
  asyncio.run(main())
