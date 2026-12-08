# Project 1 proof (7 Dec 2026)

## 1) Many sources, one job
- configs: 9 (accounts, carts, catalog, order_status, orders, payments, returns, sessions, wishlists)
- Bronze tables: 9 (carts, customers, order_items, order_status, orders, payments, products, sessions, wishlists)
- Glue jobs: ['edp-beta-bronze-load']

## 2) An update and a delete reach Bronze (orders, DMS path)
- order 5 (updated): source now = (78.71, 'C')
    Bronze: op=I  from=dms.orders  at=2026-12-06 02:36:14.939284 UTC  seq=-  total=78.71  status=O
    Bronze: op=I  from=dms_rebase.orders  at=2026-12-07 23:49:54.295944 UTC  seq=-  total=78.71  status=O
    Bronze: op=U  from=dms.orders  at=2026-12-07 23:51:40.701180 UTC  seq=002233  total=78.71  status=C
- order 4427 (deleted): source now = gone (deleted)
    Bronze: op=I  from=dms.orders  at=2026-12-06 17:26:34.599244 UTC  seq=-  total=59.71  status=O
    Bronze: op=I  from=dms_rebase.orders  at=2026-12-07 23:49:54.349679 UTC  seq=-  total=59.71  status=O
    Bronze: op=D  from=dms.orders  at=2026-12-07 23:51:40.701180 UTC  seq=002149  total=None  status=None

## 3) A rerun adds nothing
- orders rerun: SUCCEEDED; Bronze rows before 15448, after 15448; run log: files_loaded=0, rows_loaded=0, on_time=true

## 4) Counts match (Bronze rows = load-history totals)
- carts: Bronze 10174 = history 10174 over 21 files -> OK
- customers: Bronze 8338 = history 8338 over 4 files -> OK
- order_items: Bronze 33650 = history 33650 over 5 files -> OK
- order_status: Bronze 8287 = history 8287 over 16 files -> OK
- orders: Bronze 15448 = history 15448 over 5 files -> OK
- payments: Bronze 14949 = history 14949 over 5 files -> OK
- products: Bronze 2122 = history 2122 over 4 files -> OK
- sessions: Bronze 75148 = history 75148 over 65 files -> OK
- wishlists: Bronze 5 = history 5 over 1 files -> OK
- files recorded twice: 0
