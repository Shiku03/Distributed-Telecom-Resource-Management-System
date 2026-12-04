| Mode | Clients | Expected | Lost updates (mean) | RPCs per increment | ms per increment | CAS conflicts |
|---|---|---|---|---|---|---|
| naive | 2 | 200 | 100.0 | 2.00 | 0.378 | 0.0 |
| naive | 4 | 400 | 300.0 | 2.00 | 0.351 | 0.0 |
| naive | 8 | 800 | 700.0 | 2.00 | 0.339 | 0.0 |
| cas | 2 | 200 | 0.0 | 3.00 | 0.642 | 100.0 |
| cas | 4 | 400 | 0.0 | 5.00 | 0.939 | 600.0 |
| cas | 8 | 800 | 0.0 | 9.00 | 1.505 | 2800.0 |
