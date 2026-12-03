# Changelog

## [0.2.0](https://github.com/hasansezertasan/litestar_events/compare/v0.1.1...v0.2.0) (2026-12-03)


### ⚠ BREAKING CHANGES

* drop Python 3.10 support ([#9](https://github.com/hasansezertasan/litestar_events/issues/9))

### 🐛 Bug Fixes

* **deps:** lock confluent-kafka 2.16.2 for Python 3.15 wheels ([#24](https://github.com/hasansezertasan/litestar_events/issues/24)) ([98b3b18](https://github.com/hasansezertasan/litestar_events/commit/98b3b1805103b3575429e48406ff9dccce05d29c))


### 🔧 Chores

* drop Python 3.10 support ([#9](https://github.com/hasansezertasan/litestar_events/issues/9)) ([f838e41](https://github.com/hasansezertasan/litestar_events/commit/f838e41b95a0d26ab0beb369c3158f2425412e49))

## [0.1.1](https://github.com/hasansezertasan/litestar_events/compare/v0.1.0...v0.1.1) (2026-10-18)


### 🐛 Bug Fixes

* trim unrelated keywords and classifiers ([#4](https://github.com/hasansezertasan/litestar_events/issues/4)) ([3521b3b](https://github.com/hasansezertasan/litestar_events/commit/3521b3bf82a5da2c889446e11ba3e76787d889d2))

## 0.1.0 (2026-10-15)


### 🚀 Features

* carry headers and correlation id in native broker metadata ([a654525](https://github.com/hasansezertasan/litestar_events/commit/a6545252690c13539c413fb1639155d5161a5218))
* harden emitter roles, CLI tracking and request-id middleware ([e5c2d4a](https://github.com/hasansezertasan/litestar_events/commit/e5c2d4a766fe3e44bd6022afe5c9dd062a18cf2b))
* split producer and worker processes with codec, roles and local listeners ([127fadb](https://github.com/hasansezertasan/litestar_events/commit/127fadbf81ecbf422589e900f6975198b003e532))


### 🐛 Bug Fixes

* satisfy lint hooks and support signal waiting on Windows ([#3](https://github.com/hasansezertasan/litestar_events/issues/3)) ([585e21d](https://github.com/hasansezertasan/litestar_events/commit/585e21dbc47e1a5df57b576ce6b77e63efac1e58))


### 📝 Documentation

* add backend design rules for event routing and queue topology ([96a9c4a](https://github.com/hasansezertasan/litestar_events/commit/96a9c4ae7eb90d2a38b57b4d2722ace937c15339))
