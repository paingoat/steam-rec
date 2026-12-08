# Benchmark v3 — run `20261207T160150Z-1aed5df-v3full`

Protocol: global temporal split (train < 2022-09-01 ≤ val < 2022-11-01 ≤ test), same eval users and masks as v2. Config selected on validation; test evaluated once.
**A** = fit on train (comparable with v2). **B** = refit on train+val, history train+val.

| Model | val ndcg@20 | test A recall@20 | test A ndcg@20 | test B recall@20 | test B ndcg@20 | selected | fit |
|---|---|---|---|---|---|---|---|
| popularity (Spark) | 0.0309 | 0.0565 | 0.0234 | 0.0564 | 0.0237 |  |  |
| cb (Spark) | 0.0223 | 0.0440 | 0.0196 | 0.0460 | 0.0205 |  |  |
| als (Spark) | 0.0638 | 0.1246 | 0.0556 | 0.1303 | 0.0581 |  |  |
| pop_recent | 0.0488 | 0.1335 | 0.0540 | 0.1456 | 0.0753 | {"days": 30} | 0.1s |
| ease | 0.0809 | 0.1494 | 0.0661 | 0.1579 | 0.0703 | {"lam": 300.0} | 4.2s |
| ials | 0.0672 | 0.1266 | 0.0566 | 0.1320 | 0.0594 | {"factors": 64, "alpha": 5.0, "reg": 0.01} | 177.3s |
| cb_emb | 0.0226 | 0.0451 | 0.0202 | 0.0469 | 0.0210 | {"w_emb": 0.5} | 0.7s |
| sasrec | 0.0954 | 0.2097 | 0.0928 | 0.2187 | 0.0980 | {"d": 128} | 454.2s |
| two_tower | 0.0821 | 0.1487 | 0.0661 | 0.1571 | 0.0702 | {"d": 128} | 72.8s |

## Grid on validation

- `pop_recent` `days14`: ndcg@20 = 0.0456 (0.1s)
- `pop_recent` `days30`: ndcg@20 = 0.0488 (0.1s)
- `pop_recent` `days60`: ndcg@20 = 0.0464 (0.1s)
- `pop_recent` `days7`: ndcg@20 = 0.0427 (0.1s)
- `ease` `lam100`: ndcg@20 = 0.0807 (311.4s)
- `ease` `lam1000`: ndcg@20 = 0.0804 (4.2s)
- `ease` `lam300`: ndcg@20 = 0.0809 (4.2s)
- `ease` `lam3000`: ndcg@20 = 0.0794 (4.2s)
- `ials` `alpha20_factors128_reg0.01`: ndcg@20 = 0.0574 (221.7s)
- `ials` `alpha20_factors128_reg0.1`: ndcg@20 = 0.0524 (225.4s)
- `ials` `alpha20_factors64_reg0.01`: ndcg@20 = 0.0605 (176.9s)
- `ials` `alpha20_factors64_reg0.1`: ndcg@20 = 0.0583 (177.0s)
- `ials` `alpha5_factors128_reg0.01`: ndcg@20 = 0.0646 (225.1s)
- `ials` `alpha5_factors128_reg0.1`: ndcg@20 = 0.0636 (222.3s)
- `ials` `alpha5_factors64_reg0.01`: ndcg@20 = 0.0672 (177.3s)
- `ials` `alpha5_factors64_reg0.1`: ndcg@20 = 0.0670 (177.1s)
- `cb_emb` `w_emb0.5`: ndcg@20 = 0.0226 (0.7s)
- `cb_emb` `w_emb1`: ndcg@20 = 0.0203 (0.6s)
- `cb_emb` `w_emb2`: ndcg@20 = 0.0131 (0.6s)
- `sasrec` `d128`: ndcg@20 = 0.0954 (454.2s)
- `sasrec` `d64`: ndcg@20 = 0.0915 (591.8s)
- `two_tower` `d128`: ndcg@20 = 0.0821 (72.8s)
- `two_tower` `d64`: ndcg@20 = 0.0805 (77.5s)
