# Early runs with no verified release identifier

[Русская версия](../../ru/builds/unassigned.md)

The author executable could not be tied to an exact release in these runs. Their metrics remain historical observations.

| Run | Environment | Outcome | Verified bodies | Transfer, s | Warm TLS, s | Retained under load, s | Fresh under load, s | GET | HTTP 403 / 429 |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| run-087 | two peers / Drive | completed | 1 | 7.983 | 4.593 | — | — | — | — / — |
| run-090 | two peers / Drive | exact bodies, scenario failed | 2 | 300.131 | 5.970 | — | — | — | 36 / 0 |
| run-157 | two peers / Drive | exact bodies, scenario failed | 2 | 225.142 | 3.922 | — | — | — | — / — |
| run-158 | two peers / Drive | partial (0.00 MiB) | 0 | — | 4.553 | — | — | — | — / — |

A dash denotes a missing or inapplicable value. Transfer time is reported only when the payload was verified.
