# MERGE benchmark history

A permanent, append-only log — one row per `local_stress_tests` run (release gate + manual
dispatch), newest at the bottom. Written by the `merge-spill` job; the live scorecard is in
[merge-benchmark.md](merge-benchmark.md).

| Date | Run | Commit | DuckDB | delta_rs | SF | Rows | Peak RSS | Wall | OK |
|------|-----|--------|--------|----------|----|------|----------|------|----|
| 2026-07-10 | [#26](https://github.com/djouallah/duckrun/actions/runs/29089013898) | e491eaa | 1.5.4 | 1.5.0 | 1.0 | 6.0M | 2,763 MB | 136s | ✅ |
| 2026-07-10 | [#27](https://github.com/djouallah/duckrun/actions/runs/29089555777) | eea1f4e | 1.5.4 | 1.5.0 | 10.0 | 60.0M | 9,436 MB | 765s | ✅ |
| 2026-07-11 | [#65](https://github.com/djouallah/duckrun/actions/runs/29154652744) | 1ce3e01 | 1.5.4 | 1.5.0 | 10.0 | 60.0M | 9,426 MB | 915s | ✅ |
| 2026-07-12 | [#66](https://github.com/djouallah/duckrun/actions/runs/29181964514) | 28dc3de | 1.5.4 | 1.5.0 | 10.0 | 60.0M | 9,724 MB | 892s | ✅ |
| 2026-07-16 | [#67](https://github.com/djouallah/duckrun/actions/runs/29472085561) | 4e13452 | 1.5.4 | 1.5.0 | 10.0 | 60.0M | 9,353 MB | 884s | ✅ |
| 2026-07-16 | [#68](https://github.com/djouallah/duckrun/actions/runs/29483601234) | 1a586eb | 1.5.4 | 1.5.0 | 10.0 | 60.0M | 9,500 MB | 1142s | ✅ |
| 2026-07-16 | [#69](https://github.com/djouallah/duckrun/actions/runs/29498442215) | 7edd813 | 1.5.4 | 1.5.0 | 10.0 | 60.0M | 9,722 MB | 897s | ✅ |
| 2026-07-17 | [#70](https://github.com/djouallah/duckrun/actions/runs/29546579275) | 4b9b8ee | 1.5.4 | 1.5.0 | 10.0 | 60.0M | 9,553 MB | 800s | ✅ |
| 2026-07-17 | [#71](https://github.com/djouallah/duckrun/actions/runs/29581344055) | c621564 | 1.5.4 | 1.5.0 | 10.0 | 60.0M | 9,220 MB | 1208s | ✅ |
| 2026-07-17 | [#72](https://github.com/djouallah/duckrun/actions/runs/29583748763) | 2e39d0e | 1.5.4 | 1.5.0 | 10.0 | 60.0M | 9,616 MB | 976s | ✅ |
| 2026-07-18 | [#74](https://github.com/djouallah/duckrun/actions/runs/29631634129) | 8afc522 | 1.5.4 | 1.5.0 | 10.0 | 60.0M | 10,091 MB | 1175s | ✅ |
| 2026-07-19 | [#75](https://github.com/djouallah/duckrun/actions/runs/29679884940) | 1b7d537 | 1.5.4 | 1.5.0 | 10.0 | 60.0M | 9,252 MB | 1124s | ✅ |
| 2026-07-20 | [#76](https://github.com/djouallah/duckrun/actions/runs/29717661545) | f9c7e8f | 1.5.4 | 1.5.0 | 10.0 | 60.0M | 9,152 MB | 1030s | ✅ |
| 2026-07-20 | [#77](https://github.com/djouallah/duckrun/actions/runs/29726831351) | c101f04 | 1.5.4 | 1.5.0 | 10.0 | 60.0M | 9,617 MB | 1038s | ✅ |
| 2026-07-21 | [#78](https://github.com/djouallah/duckrun/actions/runs/29796715631) | 4afacd6 | 1.5.4 | 1.5.0 | 10.0 | 60.0M | 9,225 MB | 730s | ✅ |
| 2026-07-21 | [#79](https://github.com/djouallah/duckrun/actions/runs/29798145834) | df930b0 | 1.5.4 | 1.5.0 | 10.0 | 60.0M | 9,576 MB | 898s | ✅ |
| 2026-07-21 | [#80](https://github.com/djouallah/duckrun/actions/runs/29829512178) | d39b08c | 1.5.4 | 1.5.0 | 10.0 | 60.0M | 9,245 MB | 1012s | ✅ |
| 2026-07-21 | [#81](https://github.com/djouallah/duckrun/actions/runs/29835353920) | bf110d2 | 1.5.4 | 1.5.0 | 10.0 | 60.0M | 9,469 MB | 892s | ✅ |
| 2026-07-21 | [#82](https://github.com/djouallah/duckrun/actions/runs/29873370204) | ada8e77 | 1.5.4 | 1.5.0 | 10.0 | 60.0M | 9,304 MB | 827s | ✅ |
| 2026-07-25 | [#83](https://github.com/djouallah/duckrun/actions/runs/30153413359) | 2badb11 | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 10,164 MB | 1031s | ✅ |
| 2026-07-27 | [#84](https://github.com/djouallah/duckrun/actions/runs/30258196683) | a12610f | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 9,190 MB | 1076s | ✅ |
| 2026-07-29 | [#85](https://github.com/djouallah/duckrun/actions/runs/30498361969) | 6d7b5dd | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 10,615 MB | 1122s | ✅ |
| 2026-07-30 | [#86](https://github.com/djouallah/duckrun/actions/runs/30505267954) | 2692e4c | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 9,333 MB | 1045s | ✅ |
| 2026-07-30 | [#87](https://github.com/djouallah/duckrun/actions/runs/30525504647) | 192c3ee | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 9,338 MB | 1233s | ✅ |
| 2026-07-31 | [#88](https://github.com/djouallah/duckrun/actions/runs/30594553958) | af9e801 | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 9,437 MB | 909s | ✅ |
| 2026-08-02 | [#89](https://github.com/djouallah/duckrun/actions/runs/30750513533) | ee8fade | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 10,323 MB | 911s | ✅ |
| 2026-08-03 | [#28](https://github.com/djouallah/duckrun/actions/runs/30777796492) | 3b62fc8 | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 9,803 MB | 1061s | ✅ |
| 2026-08-03 | [#90](https://github.com/djouallah/duckrun/actions/runs/30782232941) | 28f5ca1 | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 9,613 MB | 1078s | ✅ |
| 2026-08-03 | [#29](https://github.com/djouallah/duckrun/actions/runs/30787288654) | 2a68d60 | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 9,382 MB | 1044s | ✅ |
| 2026-08-03 | [#91](https://github.com/djouallah/duckrun/actions/runs/30788694619) | 2a68d60 | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 9,428 MB | 825s | ✅ |
| 2026-08-03 | [#92](https://github.com/djouallah/duckrun/actions/runs/30810956744) | f17aaaa | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 9,592 MB | 935s | ✅ |
| 2026-08-04 | [#93](https://github.com/djouallah/duckrun/actions/runs/30874190571) | 52a6062 | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 9,643 MB | 1020s | ✅ |
| 2026-08-04 | [#94](https://github.com/djouallah/duckrun/actions/runs/30920579835) | 92f4f22 | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 9,611 MB | 1085s | ✅ |
| 2026-08-04 | [#95](https://github.com/djouallah/duckrun/actions/runs/30959757609) | 9645e1a | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 9,499 MB | 798s | ✅ |
| 2026-08-05 | [#96](https://github.com/djouallah/duckrun/actions/runs/30981560637) | 206a6db | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 8,727 MB | 997s | ✅ |
| 2026-08-06 | [#97](https://github.com/djouallah/duckrun/actions/runs/31069832866) | b825720 | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 8,926 MB | 1221s | ✅ |
| 2026-08-07 | [#98](https://github.com/djouallah/duckrun/actions/runs/31158636537) | 2cfc057 | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 8,641 MB | 802s | ✅ |
| 2026-08-09 | [#99](https://github.com/djouallah/duckrun/actions/runs/31311123572) | 3f7a0c5 | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 8,814 MB | 812s | ✅ |
| 2026-08-11 | [#100](https://github.com/djouallah/duckrun/actions/runs/31488266797) | 0797118 | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 8,593 MB | 966s | ✅ |
| 2026-08-14 | [#101](https://github.com/djouallah/duckrun/actions/runs/31769185611) | 1630474 | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 8,425 MB | 776s | ✅ |
| 2026-08-15 | [#102](https://github.com/djouallah/duckrun/actions/runs/31870112873) | 731c5e1 | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 7,473 MB | 1041s | ✅ |
| 2026-08-15 | [#103](https://github.com/djouallah/duckrun/actions/runs/31890333884) | d4650dc | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 8,607 MB | 771s | ✅ |
| 2026-08-16 | [#104](https://github.com/djouallah/duckrun/actions/runs/31935426045) | 2707b5b | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 8,742 MB | 974s | ✅ |
| 2026-08-17 | [#105](https://github.com/djouallah/duckrun/actions/runs/31980431308) | 0d09ac7 | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 9,174 MB | 885s | ✅ |
| 2026-08-17 | [#106](https://github.com/djouallah/duckrun/actions/runs/32022380973) | 7ef4a2c | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 8,584 MB | 1040s | ✅ |
| 2026-08-17 | [#107](https://github.com/djouallah/duckrun/actions/runs/32036909334) | b8d2280 | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 7,228 MB | 1513s | ✅ |
| 2026-08-17 | [#108](https://github.com/djouallah/duckrun/actions/runs/32078831292) | a85a505 | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 8,878 MB | 909s | ✅ |
| 2026-08-18 | [#111](https://github.com/djouallah/duckrun/actions/runs/32139256413) | 1682fec | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 9,055 MB | 1025s | ✅ |
| 2026-08-19 | [#112](https://github.com/djouallah/duckrun/actions/runs/32217373837) | 6275588 | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 8,435 MB | 1209s | ✅ |
| 2026-08-28 | [#30](https://github.com/djouallah/duckrun/actions/runs/33144316304) | af38a2a | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 8,897 MB | 1193s | ✅ |
| 2026-08-28 | [#31](https://github.com/djouallah/duckrun/actions/runs/33147119003) | 7633cb5 | 1.5.5 | 1.5.0 | 9.0 | 54.0M | 8,179 MB | 1030s | ✅ |
| 2026-08-28 | [#1](https://github.com/djouallah/duckrun/actions/runs/33150943097) | 4544d30 | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 9,338 MB | 3010s | ✅ |
| 2026-08-28 | [#115](https://github.com/djouallah/duckrun/actions/runs/33156666440) | d351274 | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 8,875 MB | 1939s | ✅ |
| 2026-08-28 | [#116](https://github.com/djouallah/duckrun/actions/runs/33174641078) | b01d139 | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 8,468 MB | 1292s | ✅ |
| 2026-09-02 | [#117](https://github.com/djouallah/duckrun/actions/runs/33597312681) | 27ecc21 | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 7,123 MB | 1632s | ✅ |
| 2026-09-07 | [#118](https://github.com/djouallah/duckrun/actions/runs/34080208186) | a8f8027 | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 8,583 MB | 1228s | ✅ |
| 2026-09-07 | [#119](https://github.com/djouallah/duckrun/actions/runs/34113751206) | 1bfab23 | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 7,240 MB | 3116s | ✅ |
| 2026-09-15 | [#121](https://github.com/djouallah/duckrun/actions/runs/34971728412) | d2b94e4 | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 9,058 MB | 2014s | ✅ |
| 2026-09-17 | [#122](https://github.com/djouallah/duckrun/actions/runs/35206042721) | fc320c6 | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 7,717 MB | 1831s | ✅ |
| 2026-09-18 | [#123](https://github.com/djouallah/duckrun/actions/runs/35325906448) | 619d26b | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 7,450 MB | 1713s | ✅ |
| 2026-09-23 | [#124](https://github.com/djouallah/duckrun/actions/runs/35825761503) | b657e91 | 1.5.5 | 1.5.0 | 10.0 | 60.0M | 7,067 MB | 2647s | ✅ |
| 2026-10-18 | [#130](https://github.com/djouallah/duckrun/actions/runs/39098082147) | 9892ee3 | 1.5.6 | 1.5.0 | 10.0 | 60.0M | 7,304 MB | 1456s | ✅ |
| 2026-10-22 | [#6](https://github.com/djouallah/duckrun/actions/runs/39745626961) | a98f1d3 | 2.0.0 | 1.5.0 | 10.0 | 60.0M | 9,074 MB | 1694s | ✅ |
| 2026-10-22 | [#132](https://github.com/djouallah/duckrun/actions/runs/39753268397) | a98f1d3 | 2.0.0 | 1.5.0 | 10.0 | 60.0M | 8,964 MB | 1293s | ✅ |
| 2026-11-23 | [#133](https://github.com/djouallah/duckrun/actions/runs/45277098077) | 993ad72 | 2.0.1 | 1.7.0 | 10.0 | 60.0M | 13,874 MB | 717s | ✅ |
| 2026-11-25 | [#134](https://github.com/djouallah/duckrun/actions/runs/45530464505) | 2e69941 | 2.0.1 | 1.7.0 | 10.0 | 60.0M | 13,893 MB | 683s | ✅ |
| 2026-11-27 | [#135](https://github.com/djouallah/duckrun/actions/runs/45926826117) | 20a7ab6 | 2.0.1 | 1.7.0 | 10.0 | 60.0M | 13,893 MB | 700s | ✅ |
| 2026-11-27 | [#136](https://github.com/djouallah/duckrun/actions/runs/45950120714) | 4a5dbb1 | 2.0.1 | 1.7.0 | 10.0 | 60.0M | 14,101 MB | 889s | ✅ |
| 2026-11-27 | [#137](https://github.com/djouallah/duckrun/actions/runs/45954555597) | 4adad1e | 2.0.1 | 1.7.0 | 10.0 | 60.0M | 13,884 MB | 835s | ✅ |
| 2026-11-30 | [#138](https://github.com/djouallah/duckrun/actions/runs/46348488712) | 6609f53 | 2.0.1 | 1.7.0 | 10.0 | 60.0M | 13,817 MB | 718s | ✅ |
