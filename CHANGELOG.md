# Changelog

## [0.9.0](https://github.com/orcher-io/orcher/compare/v0.8.1...v0.9.0) (2027-01-01)


### ⚠ BREAKING CHANGES

* **workflows:** start a workflow id only once unless the start allows a rerun ([#431](https://github.com/orcher-io/orcher/issues/431))

### Features

* **actors:** count each worker's waits by the heartbeat interval it names ([#422](https://github.com/orcher-io/orcher/issues/422)) ([609198a](https://github.com/orcher-io/orcher/commit/609198a6b667bb644e7b22f91c5e1f2b9bd3152b))
* **workers:** serve the worker stream by default ([#414](https://github.com/orcher-io/orcher/issues/414)) ([0c1103f](https://github.com/orcher-io/orcher/commit/0c1103fcf332da2037d62e8892fcb984801aed6a))
* **workflows:** answer an update asked again under its id from the run's journal ([#421](https://github.com/orcher-io/orcher/issues/421)) ([41f0b3d](https://github.com/orcher-io/orcher/commit/41f0b3d704cccca5a21eaf4173973ca3319f7475))
* **workflows:** answer DescribeTaskQueue from the poller records ([#437](https://github.com/orcher-io/orcher/issues/437)) ([f92fc83](https://github.com/orcher-io/orcher/commit/f92fc836786a607128946eaf861bb6ab107dc65b))


### Bug Fixes

* **actors:** move a killed worker's actor operations on sooner ([#434](https://github.com/orcher-io/orcher/issues/434)) ([53f0717](https://github.com/orcher-io/orcher/commit/53f071747b6bd890dd8c84d961fdce6f42e78fcf))
* **actors:** sweep instance records no live worker holds ([#420](https://github.com/orcher-io/orcher/issues/420)) ([3dec48e](https://github.com/orcher-io/orcher/commit/3dec48ec8548936b2805a5fe9f3f3c711b290920))
* **actors:** take back an operation whose call ends before it is queued ([#418](https://github.com/orcher-io/orcher/issues/418)) ([9f59f4e](https://github.com/orcher-io/orcher/commit/9f59f4ee5d7fa7807e6a71824257a30896dad50c))
* **auth:** fetch the identity provider's keys with no lock held ([#417](https://github.com/orcher-io/orcher/issues/417)) ([afd8885](https://github.com/orcher-io/orcher/commit/afd888534e06feadad1c6bfcd8d81dde77583f4d))
* **cluster:** answer a lost database connection UNAVAILABLE before the database is found down ([#415](https://github.com/orcher-io/orcher/issues/415)) ([463f66a](https://github.com/orcher-io/orcher/commit/463f66a936908ccddb2f5afb73125abc96b20846))
* **dispatch:** give tasks handed back to a worker that names no process to the claim's process ([#425](https://github.com/orcher-io/orcher/issues/425)) ([3eade12](https://github.com/orcher-io/orcher/commit/3eade1288f6f0b92793a59808d2380cd56cc52c3))
* **orchestrator:** refuse a clustered start without an id, and report config errors without their text ([#419](https://github.com/orcher-io/orcher/issues/419)) ([d5dd440](https://github.com/orcher-io/orcher/commit/d5dd440232f25b2cbbfabdc3dffcc05349889c35))
* **sessions:** check a session's credential while it is open, and bound what it holds ([#412](https://github.com/orcher-io/orcher/issues/412)) ([cfeb436](https://github.com/orcher-io/orcher/commit/cfeb4363a5d0ca7ff4f958051618ae3e74189954))
* **sessions:** hand a revoked or gone worker's work on after the disconnect grace ([#429](https://github.com/orcher-io/orcher/issues/429)) ([7fd2251](https://github.com/orcher-io/orcher/commit/7fd2251fe333c7c2a84d6611526c3304fa582491))
* **sessions:** keep a dropped session's actor registration for the disconnect grace ([#436](https://github.com/orcher-io/orcher/issues/436)) ([8b8b5a6](https://github.com/orcher-io/orcher/commit/8b8b5a67969b6f7418416af9f8c811f0c49ed3e9))
* **tasks:** hand a retry out when its backoff ends ([#424](https://github.com/orcher-io/orcher/issues/424)) ([bc25131](https://github.com/orcher-io/orcher/commit/bc25131c5bfca3edff27a9fa2f4827819c8ce2cd))
* **workers:** fail a run or task once when its data holds a NUL character ([#430](https://github.com/orcher-io/orcher/issues/430)) ([351b708](https://github.com/orcher-io/orcher/commit/351b7088d8c417878a96fa025dfa40c152e43358))
* **workers:** keep a worker still connected to another engine from being taken for gone ([#432](https://github.com/orcher-io/orcher/issues/432)) ([6bc6032](https://github.com/orcher-io/orcher/commit/6bc6032e4e0274c3f96cf3df20c708dec70402c3))
* **workflows:** start a workflow id only once unless the start allows a rerun ([#431](https://github.com/orcher-io/orcher/issues/431)) ([d53e708](https://github.com/orcher-io/orcher/commit/d53e708b4d9d11a1ff0073464364148857a0b425))


### Performance

* **actors:** take actor operations in turns between organizations ([#427](https://github.com/orcher-io/orcher/issues/427)) ([4232aee](https://github.com/orcher-io/orcher/commit/4232aeedfff5edc240f7a2456cb933e75c88801c))
* **dispatch:** a new run marks its own database instead of waking every poll ([#423](https://github.com/orcher-io/orcher/issues/423)) ([27fb232](https://github.com/orcher-io/orcher/commit/27fb2329e7b2cab8613c1bd31ff74cb048a5d10f))
* **fairness:** take turns between organizations before priority ([#428](https://github.com/orcher-io/orcher/issues/428)) ([0e6a9ee](https://github.com/orcher-io/orcher/commit/0e6a9eecc75c51cc8e8cc9d2151ce688f83e4584))
* **tasks:** hand out due retries in turns by organization, queue and task ([#433](https://github.com/orcher-io/orcher/issues/433)) ([fd401f0](https://github.com/orcher-io/orcher/commit/fd401f036e5b7c768954b26f1c3b3e69c6762601))
* **tasks:** take the retry sweep in turns between organizations ([#435](https://github.com/orcher-io/orcher/issues/435)) ([4897004](https://github.com/orcher-io/orcher/commit/4897004a3a6c9397fa095985748028476c2bb6c6))
* **tasks:** time a task out at its deadline, not at the next sweep ([#426](https://github.com/orcher-io/orcher/issues/426)) ([cf3d3e8](https://github.com/orcher-io/orcher/commit/cf3d3e8901fc351410a5dd297d924ac35f53555a))

## [0.8.1](https://github.com/orcher-io/orcher/compare/v0.8.0...v0.8.1) (2026-12-31)


### Bug Fixes

* **cluster:** an engine starts while a shard database does not answer ([#411](https://github.com/orcher-io/orcher/issues/411)) ([69232c4](https://github.com/orcher-io/orcher/commit/69232c4bfe24ccff753c8491f66ab98d396f2265))
* **core:** move questions to the new owner when their engine stops ([#405](https://github.com/orcher-io/orcher/issues/405)) ([1ba98a9](https://github.com/orcher-io/orcher/commit/1ba98a96f74c69c5efd6b19dde3ce872b82ce903))
* **storage:** expired-claim sweeps skip rows another holds ([#408](https://github.com/orcher-io/orcher/issues/408)) ([f96b87b](https://github.com/orcher-io/orcher/commit/f96b87b00fffa2525886071157bb00b3ebdc12d2))
* **storage:** keep a run's answers and carried updates on its database ([#407](https://github.com/orcher-io/orcher/issues/407)) ([44ef806](https://github.com/orcher-io/orcher/commit/44ef8062c35584f64cdedf0a7f71dd7596f37ace))
* **storage:** sweep a closed run's kept answers soon after it closes ([#406](https://github.com/orcher-io/orcher/issues/406)) ([eb38785](https://github.com/orcher-io/orcher/commit/eb38785fe0b0c030c69608d54da7550952ea2cb5))
* **workflows:** a completion refused while a database is down gives its permit back ([#410](https://github.com/orcher-io/orcher/issues/410)) ([5def967](https://github.com/orcher-io/orcher/commit/5def9672eb7b841cfcb5e5badc7d6930c52f982a))
* **workflows:** forget an update's carry only if no later one happened ([#404](https://github.com/orcher-io/orcher/issues/404)) ([4946976](https://github.com/orcher-io/orcher/commit/49469768b9a2158e2e038c70a656bdb0767699b0))


### Performance

* **storage:** keep runs held for a saved completion out of claims ([#409](https://github.com/orcher-io/orcher/issues/409)) ([a8e37d4](https://github.com/orcher-io/orcher/commit/a8e37d49c2b4ca5ca5fea140c164846d91d7e1c8))

## [0.8.0](https://github.com/orcher-io/orcher/compare/v0.7.23...v0.8.0) (2026-12-31)


### ⚠ BREAKING CHANGES

* **config:** refuse settings the engine cannot use ([#380](https://github.com/orcher-io/orcher/issues/380))

### Features

* **actors:** limit actor operations per organization ([#387](https://github.com/orcher-io/orcher/issues/387)) ([8620a8f](https://github.com/orcher-io/orcher/commit/8620a8f5c580839f6934fadae963194de3a82b7b))
* **chart:** add a Helm chart for the engine ([#388](https://github.com/orcher-io/orcher/issues/388)) ([ae614b4](https://github.com/orcher-io/orcher/commit/ae614b4f2557368fc0e76a230e6ee314d1d328c9))


### Bug Fixes

* **actors:** free a dead worker's key on an engine running alone ([#391](https://github.com/orcher-io/orcher/issues/391)) ([629cf42](https://github.com/orcher-io/orcher/commit/629cf42338cc52721f71f57c81b87e468cf0b806))
* **actors:** free a dead worker's keys in seconds and let a stopping worker finish its operations ([#375](https://github.com/orcher-io/orcher/issues/375)) ([d095ba0](https://github.com/orcher-io/orcher/commit/d095ba0e42a9bae7c613cd11c4ab9e1d8fd01a8e))
* **actors:** honour an actor call's timeout_ms ([#386](https://github.com/orcher-io/orcher/issues/386)) ([edbd524](https://github.com/orcher-io/orcher/commit/edbd524b37cbcf339201a6c03d142adf06646b1f))
* **cluster:** a database check cut off connects afresh next time ([#402](https://github.com/orcher-io/orcher/issues/402)) ([7419c11](https://github.com/orcher-io/orcher/commit/7419c111ca7001c4ac904a5b065aac30b484da5b))
* **cluster:** lock each shard on its own while acquiring it ([#381](https://github.com/orcher-io/orcher/issues/381)) ([33714b0](https://github.com/orcher-io/orcher/commit/33714b0af233757160fb68ac3f5408162ccbbd82))
* **cluster:** release what an engine's earlier process claimed when it restarts in place ([#384](https://github.com/orcher-io/orcher/issues/384)) ([d5623ea](https://github.com/orcher-io/orcher/commit/d5623ead2dfa341dbcf6f13aed3951c1bee726d3))
* **cluster:** split shards by the list of databases in use while engines get a new list ([#394](https://github.com/orcher-io/orcher/issues/394)) ([423471b](https://github.com/orcher-io/orcher/commit/423471b0932c03f75f1c5a4218743bc8b203a6dc))
* **config:** refuse settings the engine cannot use ([#380](https://github.com/orcher-io/orcher/issues/380)) ([ce6116b](https://github.com/orcher-io/orcher/commit/ce6116bc21114a29b094c398226397d7176ac5ca))
* **deps:** bump rsa from 0.9.9 to 0.9.10 ([#300](https://github.com/orcher-io/orcher/issues/300)) ([9152b7b](https://github.com/orcher-io/orcher/commit/9152b7b0047d2b9636d8beb3c90af54e48095d32))
* **engine:** keep working on healthy shard databases through a long outage ([#379](https://github.com/orcher-io/orcher/issues/379)) ([5ac0ee2](https://github.com/orcher-io/orcher/commit/5ac0ee28c33fe2230fa06d33b08ee80ba6d1f9f9))
* **events:** deliver a run's sends to a workflow in the order sent ([#392](https://github.com/orcher-io/orcher/issues/392)) ([230efef](https://github.com/orcher-io/orcher/commit/230efef9fc2ffc5c6911fee270a8b01175f7dbc7))
* **storage:** say when the database server's connection limit is what requests wait on ([#382](https://github.com/orcher-io/orcher/issues/382)) ([898f112](https://github.com/orcher-io/orcher/commit/898f1127a229c0525fe0500380eb3bac1bca8c5f))
* **tasks:** retry a task without a policy as the SDKs' default does ([#393](https://github.com/orcher-io/orcher/issues/393)) ([0c0b2bb](https://github.com/orcher-io/orcher/commit/0c0b2bb9493f8bf606d9edbf8de5a8f0bd86b214))
* **worker-session:** let a worker go soon when it does not answer the drain request ([#383](https://github.com/orcher-io/orcher/issues/383)) ([e06e8c2](https://github.com/orcher-io/orcher/commit/e06e8c2b9709f0770a91b503826fb0216bd2e2c5))
* **worker-session:** look for cancellations once per interval, not once per pushed task ([#377](https://github.com/orcher-io/orcher/issues/377)) ([3f67812](https://github.com/orcher-io/orcher/commit/3f67812a05bc11356c0c34e58da2bb7a0cc53bf4))
* **workflows:** a poll from a worker at capacity waits for a permit ([#401](https://github.com/orcher-io/orcher/issues/401)) ([7c1339c](https://github.com/orcher-io/orcher/commit/7c1339c328352e0ba3110bd50f9cff5094ea4f4b))
* **workflows:** a workflow completion takes effect whole or not at all ([#397](https://github.com/orcher-io/orcher/issues/397)) ([5802eb4](https://github.com/orcher-io/orcher/commit/5802eb4794033fce95e933fb2e1a8cc441660ae4))
* **workflows:** answer a question from a history that has the update before it ([#389](https://github.com/orcher-io/orcher/issues/389)) ([80bb9a4](https://github.com/orcher-io/orcher/commit/80bb9a4b5a8f483126811c2d1973f76f54d7f22d))
* **workflows:** choose the rows the answer sweeps delete once ([#400](https://github.com/orcher-io/orcher/issues/400)) ([3b06bdb](https://github.com/orcher-io/orcher/commit/3b06bdbf6f1b7692d29970e7768d5495abab147d))
* **workflows:** relay queries and updates to the run's engine ([#390](https://github.com/orcher-io/orcher/issues/390)) ([282477c](https://github.com/orcher-io/orcher/commit/282477c68b6d444224e3d9785587e6b48b0c47f7))


### Performance

* **sessions:** ask every engine of the cluster for activations ([#399](https://github.com/orcher-io/orcher/issues/399)) ([b938129](https://github.com/orcher-io/orcher/commit/b93812999e8d39fc45ab904967aac4cbb9de9115))
* **worker-session:** hand a completion's new tasks to its session against its credit ([#378](https://github.com/orcher-io/orcher/issues/378)) ([4e5ebe7](https://github.com/orcher-io/orcher/commit/4e5ebe7a259c351edded5f038a159a477b79d52a))

## [0.7.23](https://github.com/orcher-io/orcher/compare/v0.7.22...v0.7.23) (2026-12-29)


### Bug Fixes

* **cluster:** acquire a shard once when two writes find it uncached ([#376](https://github.com/orcher-io/orcher/issues/376)) ([3bd9276](https://github.com/orcher-io/orcher/commit/3bd9276bd8dfd09e0a25eb13d84a9e6e2da85687))
* **grpc:** deliver every answer before a finished connection closes ([#373](https://github.com/orcher-io/orcher/issues/373)) ([d6ce2f7](https://github.com/orcher-io/orcher/commit/d6ce2f776933e543e7358d91bebd8f7afa6c614a))
* keep each run on its database when a shard database is added ([#367](https://github.com/orcher-io/orcher/issues/367)) ([d9db1ac](https://github.com/orcher-io/orcher/commit/d9db1acbfa19ed550347142e06e58de3afb9a308))
* keep working when one shard database is down ([#363](https://github.com/orcher-io/orcher/issues/363)) ([d9db1ac](https://github.com/orcher-io/orcher/commit/d9db1acbfa19ed550347142e06e58de3afb9a308))
* **logging:** count requests failed by a down shard database in one line ([#374](https://github.com/orcher-io/orcher/issues/374)) ([8d1e042](https://github.com/orcher-io/orcher/commit/8d1e042e58f5ace53804ee71b3c3ed319ef41118))
* **timers:** release a timer only under the claim that took it ([#371](https://github.com/orcher-io/orcher/issues/371)) ([c4d9034](https://github.com/orcher-io/orcher/commit/c4d90345a3ed2075f87cb98db9fee6c53da77619))
* **worker-sessions:** deliver the answers under way before a stopping engine moves its workers ([#368](https://github.com/orcher-io/orcher/issues/368)) ([23f548c](https://github.com/orcher-io/orcher/commit/23f548c2154b5c3d77f30e70ed8e8809e2596e0c))
* **worker-sessions:** stop an engine in time when a worker stops reading its stream ([#372](https://github.com/orcher-io/orcher/issues/372)) ([94b3d70](https://github.com/orcher-io/orcher/commit/94b3d707f51b78ba88ceb06db503c07cc4e463e5))


### Performance

* **storage:** check a connection given back to the pool at most once a second ([d9db1ac](https://github.com/orcher-io/orcher/commit/d9db1acbfa19ed550347142e06e58de3afb9a308))

## [0.7.22](https://github.com/orcher-io/orcher/compare/v0.7.21...v0.7.22) (2026-12-28)


### Features

* **execution:** let a worker ask which runs are no longer open ([#352](https://github.com/orcher-io/orcher/issues/352)) ([1cc5517](https://github.com/orcher-io/orcher/commit/1cc55179956546c4e09dd414442b31b79ecbff59))
* **worker-session:** metrics for worker sessions, and a transport label on poll metrics ([#358](https://github.com/orcher-io/orcher/issues/358)) ([dc8092a](https://github.com/orcher-io/orcher/commit/dc8092abf5eaa5ecbbcffb936c6093828feb4ab2))


### Bug Fixes

* **actors:** keep actor changes and keys answering when engines restart ([#361](https://github.com/orcher-io/orcher/issues/361)) ([318b0d6](https://github.com/orcher-io/orcher/commit/318b0d6e2f3ee6ab5e0b44f70441da1bd93d0db3))
* **auth:** answer UNAVAILABLE when a credential cannot be checked ([#360](https://github.com/orcher-io/orcher/issues/360)) ([6f03561](https://github.com/orcher-io/orcher/commit/6f03561e84771d090c4d150d18bbcd03d6bb1429))
* **journal:** plan a run's journal lookups for the run's real length ([#357](https://github.com/orcher-io/orcher/issues/357)) ([d0e0b7c](https://github.com/orcher-io/orcher/commit/d0e0b7c3e30ab505f0484e478a0dfa32f8533ac7))
* **storage:** end transactions when a request is cancelled ([#362](https://github.com/orcher-io/orcher/issues/362)) ([af8c559](https://github.com/orcher-io/orcher/commit/af8c559eb3029fb7ad4c0dd8a4ded98a3182ac00))
* **timers:** put back unfired timers when an engine stops ([#364](https://github.com/orcher-io/orcher/issues/364)) ([fa0cd0a](https://github.com/orcher-io/orcher/commit/fa0cd0a5578827fad5c103c0991c6e8e0589875c))
* **timers:** wake the timer processor of the database a timer is on ([#366](https://github.com/orcher-io/orcher/issues/366)) ([e865483](https://github.com/orcher-io/orcher/commit/e86548310d6924deae1855d825eacf3a1211acc0))
* **worker-sessions:** let an engine stop while worker streams are open ([#365](https://github.com/orcher-io/orcher/issues/365)) ([52fd6c4](https://github.com/orcher-io/orcher/commit/52fd6c4b70c57bcfbe4db0af78585ad1d8805f76))


### Documentation

* name the Go and Java SDKs in the README ([#355](https://github.com/orcher-io/orcher/issues/355)) ([3a5715b](https://github.com/orcher-io/orcher/commit/3a5715b7c6dec25d20e9150eca5681b150bdd070))

## [0.7.21](https://github.com/orcher-io/orcher/compare/v0.7.20...v0.7.21) (2026-12-27)


### Features

* send activations too large for the worker in journal parts ([#342](https://github.com/orcher-io/orcher/issues/342)) ([af9bd8a](https://github.com/orcher-io/orcher/commit/af9bd8a6675edff0c4b657d7dea4f10bd7f6e93d))


### Bug Fixes

* **journal:** limit activations sent in parts and size journal reads in the database ([#346](https://github.com/orcher-io/orcher/issues/346)) ([d5edfa9](https://github.com/orcher-io/orcher/commit/d5edfa96b0bfec0de02ab0848903a48992f3ef5b))
* **k8s:** size the bundle's pools for the listener connections ([#350](https://github.com/orcher-io/orcher/issues/350)) ([0304b89](https://github.com/orcher-io/orcher/commit/0304b896c50ae76a223b922ebe910eb7d0a9d151))
* **metrics:** answer a scrape within seconds while the database is down ([#344](https://github.com/orcher-io/orcher/issues/344)) ([fe885bb](https://github.com/orcher-io/orcher/commit/fe885bbc8c42c548fae47f9d30439b6d6df6db64))
* **retention:** delete a run's step rows with the run ([#343](https://github.com/orcher-io/orcher/issues/343)) ([3ba6822](https://github.com/orcher-io/orcher/commit/3ba68223ead81e43b91ea2c269d270e0b4a26e49))
* **storage:** give change listeners their own connections, not the pool's ([#347](https://github.com/orcher-io/orcher/issues/347)) ([63034b3](https://github.com/orcher-io/orcher/commit/63034b33e3e793208972006e7f7c322f1c0ac1e2))
* **workflows:** deliver a sent event once, and never lose it ([#351](https://github.com/orcher-io/orcher/issues/351)) ([c42106b](https://github.com/orcher-io/orcher/commit/c42106b9f0f22f2eeaadf1994c1944ebda395aed))


### Documentation

* **upgrading:** say a retried event can arrive late, and check event_sends before a rollback ([#356](https://github.com/orcher-io/orcher/issues/356)) ([f3481f1](https://github.com/orcher-io/orcher/commit/f3481f1af86bc7196a7df303353d994d1e8e457f))

## [0.7.20](https://github.com/orcher-io/orcher/compare/v0.7.19...v0.7.20) (2026-12-26)


### Features

* **workers:** show whether each worker polls or is on the worker stream ([#334](https://github.com/orcher-io/orcher/issues/334)) ([f6eb4fd](https://github.com/orcher-io/orcher/commit/f6eb4fdfed97f9f6ff3ea00db5b635c81b6048fc))


### Bug Fixes

* **activations:** carry a run's input once, as the activation's input ([#341](https://github.com/orcher-io/orcher/issues/341)) ([aaa181c](https://github.com/orcher-io/orcher/commit/aaa181c4bc8c7434fa7def05f1592340a808aa64))
* **admission:** keep start-rate slots within a day apart and a year ahead ([#337](https://github.com/orcher-io/orcher/issues/337)) ([34a1879](https://github.com/orcher-io/orcher/commit/34a187977eeadbfdb25c35b3e38a610306e39614))
* **journal:** send runs' stored payloads, not null or text, in the journal ([#339](https://github.com/orcher-io/orcher/issues/339)) ([ca9e96b](https://github.com/orcher-io/orcher/commit/ca9e96b4af05c330fdb4fe782a78d20e8e884583))
* **schedules:** read a schedule's run limit as the run counts are ([#340](https://github.com/orcher-io/orcher/issues/340)) ([d22622a](https://github.com/orcher-io/orcher/commit/d22622ab3ac504b0ff42ae318cc7a0648adb850c))


### Documentation

* link the Discord server ([#338](https://github.com/orcher-io/orcher/issues/338)) ([ee8688f](https://github.com/orcher-io/orcher/commit/ee8688f3aea64b3e58d706b34a6939558f7500b7))

## [0.7.19](https://github.com/orcher-io/orcher/compare/v0.7.18...v0.7.19) (2026-12-25)


### Features

* **namespace:** set rate limits and other settings by key, over gRPC and REST ([#332](https://github.com/orcher-io/orcher/issues/332)) ([4a132d1](https://github.com/orcher-io/orcher/commit/4a132d15788b2f8431fbe99d104c9010666b9feb))
* refuse an actor state write from an operation the instance's owner is not running ([#135](https://github.com/orcher-io/orcher/issues/135)) ([8806be1](https://github.com/orcher-io/orcher/commit/8806be1862d064bcd0acda603a6f149821d2be9e))


### Bug Fixes

* **metrics:** measure schedule-to-start from when work became ready ([#330](https://github.com/orcher-io/orcher/issues/330)) ([7c11cf1](https://github.com/orcher-io/orcher/commit/7c11cf154eb09666ab640befb15445a6895ff6f2))
* **namespace:** bound a namespace's retention period ([#329](https://github.com/orcher-io/orcher/issues/329)) ([5556e2f](https://github.com/orcher-io/orcher/commit/5556e2f38d58fb34ff95a74ad0a908d1aa782000))
* **retention:** a namespace's period covers its runs' journals and tasks ([#327](https://github.com/orcher-io/orcher/issues/327)) ([3ee7719](https://github.com/orcher-io/orcher/commit/3ee771925f8b85fef789ab0efa020ce4abce283b))
* **retries:** say a task failed for good, not that it moved to the DLQ ([#333](https://github.com/orcher-io/orcher/issues/333)) ([c14e76c](https://github.com/orcher-io/orcher/commit/c14e76cc857902856ffd1e2889a0240f40436ab4))

## [0.7.18](https://github.com/orcher-io/orcher/compare/v0.7.17...v0.7.18) (2026-12-25)


### Features

* **namespace:** keep a namespace's runs for its own retention period ([#326](https://github.com/orcher-io/orcher/issues/326)) ([87e1ff7](https://github.com/orcher-io/orcher/commit/87e1ff73a1c6ef9e91050e2b8e63c4e6778dd0f7))


### Bug Fixes

* **cluster:** give up shards an earlier process under the same name held ([#309](https://github.com/orcher-io/orcher/issues/309)) ([9031f31](https://github.com/orcher-io/orcher/commit/9031f315344949d49c8b0ccfec56e7297667dcd1))
* **dispatch:** keep owed relays per organization and within a total ([#320](https://github.com/orcher-io/orcher/issues/320)) ([cf31668](https://github.com/orcher-io/orcher/commit/cf31668e21541a93a1e21341213f822523746590))
* **dispatch:** relay polls to engines with ready runs that no waiting poll took ([#316](https://github.com/orcher-io/orcher/issues/316)) ([5a4a5c7](https://github.com/orcher-io/orcher/commit/5a4a5c7ee3fb42610d06016882212056883950f6))
* **dispatch:** return worker permits to the engine that handed the work out ([#308](https://github.com/orcher-io/orcher/issues/308)) ([c1561cc](https://github.com/orcher-io/orcher/commit/c1561cc59160e122b348b37f19f1163a7b185bdd))
* **fairness:** hold fairness.max_in_flight_per_key to its value ([#325](https://github.com/orcher-io/orcher/issues/325)) ([c0479fc](https://github.com/orcher-io/orcher/commit/c0479fc18a4502f54930c4f7f8db989c347806cf))
* **fairness:** hold rate_limit max_in_flight to its value ([#324](https://github.com/orcher-io/orcher/issues/324)) ([840deac](https://github.com/orcher-io/orcher/commit/840deacb9c7a1296ccf4272fd491303075bd65a0))
* **health:** report readiness and liveness gauges as the endpoints do ([#313](https://github.com/orcher-io/orcher/issues/313)) ([a52ee61](https://github.com/orcher-io/orcher/commit/a52ee61ac8fffd57f3ca6c65020efb51dd230e36))
* **k8s:** authenticate with API keys and keep connections within Postgres's limit ([#315](https://github.com/orcher-io/orcher/issues/315)) ([afb6c52](https://github.com/orcher-io/orcher/commit/afb6c52c5dd24836b7af06db5578c34575a0bbf4))
* **metrics:** stop warning when a batch claims fewer runs than it asked for ([#314](https://github.com/orcher-io/orcher/issues/314)) ([446becf](https://github.com/orcher-io/orcher/commit/446becfb4f8b7a29bcb9794da6118363c1adc484))
* **retention:** delete runs and tasks that ended in any final status ([#318](https://github.com/orcher-io/orcher/issues/318)) ([df81320](https://github.com/orcher-io/orcher/commit/df8132047493032b0d03f831fdd29c7219e4b101))
* **schedules:** name a cron start's schedule after its workflow id, and never replace one ([#322](https://github.com/orcher-io/orcher/issues/322)) ([68fd978](https://github.com/orcher-io/orcher/commit/68fd97897a4abf0446779d25b672c1c495b2acad))
* **server:** answer UNAVAILABLE at once while the database is down ([#312](https://github.com/orcher-io/orcher/issues/312)) ([0b8ae16](https://github.com/orcher-io/orcher/commit/0b8ae167357544fb8fa2127a83cc34130fdcf174))
* **server:** drain calls in flight on shutdown ([#307](https://github.com/orcher-io/orcher/issues/307)) ([33c2458](https://github.com/orcher-io/orcher/commit/33c24580cc14344618f67b306bd7b12e3f1e68bd))
* **storage:** let migration runners take turns ([#310](https://github.com/orcher-io/orcher/issues/310)) ([0da9fbf](https://github.com/orcher-io/orcher/commit/0da9fbf9c028883120047c16692441fa5151763c))
* **storage:** run the engine's queries without JIT compilation ([#323](https://github.com/orcher-io/orcher/issues/323)) ([15c6394](https://github.com/orcher-io/orcher/commit/15c6394d24bd564358de8939be467883356e783a))
* **worker-session:** hand back work a worker never received when its stream dropped ([#319](https://github.com/orcher-io/orcher/issues/319)) ([ee301af](https://github.com/orcher-io/orcher/commit/ee301af9f3098a2be4c3753bf241bf0e987531db))
* **worker-session:** serve a queue's credit with several requests at once ([#305](https://github.com/orcher-io/orcher/issues/305)) ([7df6f86](https://github.com/orcher-io/orcher/commit/7df6f861d3be8adba1bab411c12032efb234d3fc))


### Documentation

* **k8s:** say how to move a deployment without keys onto API keys ([#321](https://github.com/orcher-io/orcher/issues/321)) ([46dadce](https://github.com/orcher-io/orcher/commit/46dadcedfbb762cc1e9c24b2dacfafef4a8e2cbb))
* **upgrading:** name 0.7.16 and 0.7.17, and have releases name their notes ([#311](https://github.com/orcher-io/orcher/issues/311)) ([43a6f77](https://github.com/orcher-io/orcher/commit/43a6f7715d2be3afffdd41a122a75152baf092fc))

## [0.7.17](https://github.com/orcher-io/orcher/compare/v0.7.16...v0.7.17) (2026-12-24)


### Bug Fixes

* **api:** keep REST refusals' status, show run tags and count schedule runs ([#296](https://github.com/orcher-io/orcher/issues/296)) ([1b87e09](https://github.com/orcher-io/orcher/commit/1b87e097eb1abb7003ca53474965ef4661b92afe))
* **auth:** check provider tokens with jsonwebtoken 10 ([#302](https://github.com/orcher-io/orcher/issues/302)) ([9aee87f](https://github.com/orcher-io/orcher/commit/9aee87f88ad659af7c966eae2646b207ccf9c701))
* **deps:** bump quinn-proto from 0.11.13 to 0.11.19 ([#299](https://github.com/orcher-io/orcher/issues/299)) ([038ba45](https://github.com/orcher-io/orcher/commit/038ba45ee1cbc4e99be110548de4d338de841b6b))
* **deps:** bump serde_with from 3.16.1 to 3.25.0 ([#298](https://github.com/orcher-io/orcher/issues/298)) ([df180bb](https://github.com/orcher-io/orcher/commit/df180bb94711165b8a25e9084cbefa8ab5b5f1c2))
* **storage:** refuse databases that don't deliver notifications ([#303](https://github.com/orcher-io/orcher/issues/303)) ([24292c9](https://github.com/orcher-io/orcher/commit/24292c90c48960d0f379c083e38d48606b2a66d5))

## [0.7.16](https://github.com/orcher-io/orcher/compare/v0.7.15...v0.7.16) (2026-12-23)


### Features

* **core:** serve worker sessions, work pushed against worker credits beside polling ([3507f7d](https://github.com/orcher-io/orcher/commit/3507f7d2288eaa07d1856f2432f37af1243da105))
* **monitoring:** record the sync-match, waiter, claim, pool and cluster metrics ([31d62aa](https://github.com/orcher-io/orcher/commit/31d62aacc0ac682b873cd4807ebb42b1d01b3473))
* move open runs to the current release when its code replays them ([#250](https://github.com/orcher-io/orcher/issues/250)) ([075a002](https://github.com/orcher-io/orcher/commit/075a002098b030a7df030e6eee4b2ce26677c725))
* **sessions:** push task cancels, serve hand-backs and session resume ([#289](https://github.com/orcher-io/orcher/issues/289)) ([b21ed2d](https://github.com/orcher-io/orcher/commit/b21ed2d9e33ca7d9854ff08c827adfd2fdaa7f70))


### Bug Fixes

* **actor:** end a stopping worker's polls and put back undelivered operations ([#282](https://github.com/orcher-io/orcher/issues/282)) ([b0d3b2e](https://github.com/orcher-io/orcher/commit/b0d3b2e49789d08b4d09edf23f004d7bd8298faa))
* **actor:** keep actors apart by namespace ([#285](https://github.com/orcher-io/orcher/issues/285)) ([73d445d](https://github.com/orcher-io/orcher/commit/73d445d38dc6a212d7e5747dff7ebf55937916d4))
* **bench:** send the balancer's calls to the engines without delay ([#291](https://github.com/orcher-io/orcher/issues/291)) ([7d2296d](https://github.com/orcher-io/orcher/commit/7d2296d79d8fd6641a57f9c6fe654bbf094d12e3))
* check requests against their run, worker owner and origin ([#290](https://github.com/orcher-io/orcher/issues/290)) ([74df6ff](https://github.com/orcher-io/orcher/commit/74df6ffae4cdbcb5e9b35057ef654744ebba5d70))
* **core:** hand a task the headers its workflow set ([6618705](https://github.com/orcher-io/orcher/commit/66187057307d903a7205ad262c7444275bdbec10))
* **core:** register a session's worker under the queue of its first credit ([4e82d76](https://github.com/orcher-io/orcher/commit/4e82d76cbce513019eba6cd59cb34d4bf4db86db))
* **deps:** update crates with published advisories, and audit them in CI ([#286](https://github.com/orcher-io/orcher/issues/286)) ([484d3c2](https://github.com/orcher-io/orcher/commit/484d3c2a6b3781de4f9d774541f27b739927338c))
* **dispatch:** count worker capacity per organization ([#293](https://github.com/orcher-io/orcher/issues/293)) ([52d4be3](https://github.com/orcher-io/orcher/commit/52d4be3ffd7cf71059bbabc9dc52d48de5147c5d))
* **dispatch:** keep waiting polls and their wake-ups per organization ([#292](https://github.com/orcher-io/orcher/issues/292)) ([5c0f7e9](https://github.com/orcher-io/orcher/commit/5c0f7e99768fc38d7fe496ab2635d56a28683a07))
* **metrics:** serve metrics on their own address ([#294](https://github.com/orcher-io/orcher/issues/294)) ([82c17ff](https://github.com/orcher-io/orcher/commit/82c17ffaecd27ec068906277bdf733d4a318f439))
* **query:** list workflows by the requested order, time window and statuses, and describe a run's config ([#277](https://github.com/orcher-io/orcher/issues/277)) ([a94706e](https://github.com/orcher-io/orcher/commit/a94706e17cc0ba17beab2c7430da1889cb6c4b74))


### Performance

* **core:** claim from a database's outbox only when it has new rows ([c5c3b7c](https://github.com/orcher-io/orcher/commit/c5c3b7caf889f54f2547dbee3f32bb221a3756f8))
* **core:** let a suspending completion take the run from its fence ([b935fc5](https://github.com/orcher-io/orcher/commit/b935fc57f1ca8e9a7ecd233cd8ff3cf6217273cb))
* **dispatch:** hand a woken run straight to a waiting poll ([#279](https://github.com/orcher-io/orcher/issues/279)) ([6ff30e1](https://github.com/orcher-io/orcher/commit/6ff30e1e5d2a8f41898d46c8e307159f41c103bb))
* **dispatch:** relay a waiting workflow poll to the engine that owns the ready run ([#284](https://github.com/orcher-io/orcher/issues/284)) ([c00eb9a](https://github.com/orcher-io/orcher/commit/c00eb9a1f0f773f4a589e5cdacc9e87376f0c8a5))
* **results:** answer a result waiter on another engine when the run ends ([#281](https://github.com/orcher-io/orcher/issues/281)) ([1151852](https://github.com/orcher-io/orcher/commit/11518529cbfae4619f80c59e4f17191bd097ea3f))
* **storage:** append a journal entry in one round trip ([85b91a4](https://github.com/orcher-io/orcher/commit/85b91a4a3215b1fc7393b35bd88e3fd65cf1c778))
* **storage:** find a task on its run's database by the run id in its token ([ea00629](https://github.com/orcher-io/orcher/commit/ea00629bf1c8e233934aa2d6ead6a5ebfffec433))
* **storage:** look up a start's request id and workflow id in one statement per database ([174a231](https://github.com/orcher-io/orcher/commit/174a231ebb59d9de68b7d0e575e440682b80b40c))
* **storage:** stop a claim of a taken run at the run's own database ([2a96759](https://github.com/orcher-io/orcher/commit/2a967592b54d28c3b2d7eae51d19c57952d66962))


### Changes

* drop progress printing from tests, and emoji and box art from logs ([451589b](https://github.com/orcher-io/orcher/commit/451589b9365f41d024f0bccc1708c6398c4ca33f))
* keep only the monitoring code the engine uses ([#256](https://github.com/orcher-io/orcher/issues/256)) ([7ae8a64](https://github.com/orcher-io/orcher/commit/7ae8a640ba6d9aadcdbc699019d8f2d3e84dde4c))
* remove dispatch and core modules nothing uses ([#253](https://github.com/orcher-io/orcher/issues/253)) ([7ee1e07](https://github.com/orcher-io/orcher/commit/7ee1e076127052a54a33b3a0dae1ffe7b08d5d16))
* remove queue providers and settings that were never built ([#255](https://github.com/orcher-io/orcher/issues/255)) ([b2c8784](https://github.com/orcher-io/orcher/commit/b2c8784a805c65c46eb85495076cef58ce4e1cd7))
* remove storage backends nothing uses ([#254](https://github.com/orcher-io/orcher/issues/254)) ([c72a979](https://github.com/orcher-io/orcher/commit/c72a97954d76f18a1f1eb706c7d10daff6038a63))
* remove the orcher-config crate and server stubs nothing uses ([9e0b0fd](https://github.com/orcher-io/orcher/commit/9e0b0fd281574a538959d8579a64cd0bf13f5904))
* remove what #[allow(dead_code)] was hiding, and the todo! test pools ([db8d46f](https://github.com/orcher-io/orcher/commit/db8d46f01f692a1c99ce3fd6a4bf27547f19068b))
* remove what is left of Redis in the engine ([88a3a0e](https://github.com/orcher-io/orcher/commit/88a3a0e0cda8f576a3cc65e0ffedcabb70c9ccb7))


### Documentation

* comments say what the code does, not how it got here ([984e653](https://github.com/orcher-io/orcher/commit/984e6531e53a62b00e0e3a53ddf2d19ae28bdc0a))
* file UPGRADING notes under their releases, keep one example config ([0c0a706](https://github.com/orcher-io/orcher/commit/0c0a706678f439a1adca222a3060de46a9af9cd0))
* replace unmeasured speedup claims with what the code does ([1a2edd4](https://github.com/orcher-io/orcher/commit/1a2edd401e6688691bfd9e25d42c80632d5d7d1d))

## [0.7.15](https://github.com/orcher-io/orcher/compare/v0.7.14...v0.7.15) (2026-12-22)


### Features

* durable run streams (append from tasks, read from an offset) ([#217](https://github.com/orcher-io/orcher/issues/217)) ([c2fcb74](https://github.com/orcher-io/orcher/commit/c2fcb74ecd96e76f782225f51dea31b4fc482749))
* external payload storage (PayloadService, Postgres and object store backends) ([#219](https://github.com/orcher-io/orcher/issues/219)) ([cacbc30](https://github.com/orcher-io/orcher/commit/cacbc30b48c0e9ae77296551b5aab70e9a9781ac))
* keep a task's input on its TaskScheduled journal entry ([#247](https://github.com/orcher-io/orcher/issues/247)) ([42a0d38](https://github.com/orcher-io/orcher/commit/42a0d38ca94044db8d6a286accc2cb8af964eb02))
* name the release a run is bound to ([#241](https://github.com/orcher-io/orcher/issues/241)) ([c87fe96](https://github.com/orcher-io/orcher/commit/c87fe965853537f214415f6c0664ff9055787a76))
* per-task rate limits for provider limits ([#222](https://github.com/orcher-io/orcher/issues/222)) ([b4f8a10](https://github.com/orcher-io/orcher/commit/b4f8a10a5775789c9d9cf0a509d71b90326454b2))
* store a task's cost with its currency ([#244](https://github.com/orcher-io/orcher/issues/244)) ([a93cabc](https://github.com/orcher-io/orcher/commit/a93cabcd80fb086a8be6e3a438302456e563fd5e))
* store task usage and the orcher.llm header for an agent view ([#238](https://github.com/orcher-io/orcher/issues/238)) ([38b3db6](https://github.com/orcher-io/orcher/commit/38b3db680ad935bf7d6306c76b009c882ea7c5db))
* streams for actor instances (append from operations, read across operations) ([#237](https://github.com/orcher-io/orcher/issues/237)) ([2037a00](https://github.com/orcher-io/orcher/commit/2037a005a763f180df75f6decc0def8b2065a651))

## [0.7.14](https://github.com/orcher-io/orcher/compare/v0.7.13...v0.7.14) (2026-12-21)


### Features

* claims take turns between fairness keys on a queue with a backlog ([#205](https://github.com/orcher-io/orcher/issues/205)) ([f47f15d](https://github.com/orcher-io/orcher/commit/f47f15d06128efceea7f3658eaf8b69156342f29))
* per-namespace quotas at admission (start rate and open runs) ([#215](https://github.com/orcher-io/orcher/issues/215)) ([8ff8214](https://github.com/orcher-io/orcher/commit/8ff8214d29f1b54aada8c34963939875e711dc04))

## [0.7.13](https://github.com/orcher-io/orcher/compare/v0.7.12...v0.7.13) (2026-12-20)


### Features

* one fairness gate for every handout path, with per-key caps ([#197](https://github.com/orcher-io/orcher/issues/197)) ([1fc8b94](https://github.com/orcher-io/orcher/commit/1fc8b9460c94e7c30d969d4dc3898774668bcec1))

## [0.7.12](https://github.com/orcher-io/orcher/compare/v0.7.11...v0.7.12) (2026-12-20)


### Features

* hand a queue's waiting tasks out by priority ([#166](https://github.com/orcher-io/orcher/issues/166)) ([f1058b9](https://github.com/orcher-io/orcher/commit/f1058b92ca7c6f07f6a7d8b268ad817d93340d11))
* hand back eager tasks up to the slots the worker offers ([#185](https://github.com/orcher-io/orcher/issues/185)) ([91adf5c](https://github.com/orcher-io/orcher/commit/91adf5c5910f360489c3bc14a821b532e656247e))
* journal patch markers and label the run with each ([#179](https://github.com/orcher-io/orcher/issues/179)) ([9fc1c75](https://github.com/orcher-io/orcher/commit/9fc1c7599ff7f362afb5ff76e050f4379a14e4c9))
* priority on starts, children and actor operations, with a starvation guard ([#191](https://github.com/orcher-io/orcher/issues/191)) ([a883b3b](https://github.com/orcher-io/orcher/commit/a883b3b67ab262cb468a3b1474bdff7e6885edaf))
* record the step results a checkpoint carries ([#161](https://github.com/orcher-io/orcher/issues/161)) ([fc34b59](https://github.com/orcher-io/orcher/commit/fc34b597b592246804c1bab79cec39da8c02d024))
* say over REST what a running execution waits on ([#194](https://github.com/orcher-io/orcher/issues/194)) ([04a508f](https://github.com/orcher-io/orcher/commit/04a508f6d314d765e08e4dd7cec68a04b7b94093))
* serve a run's replay activation from the query service ([#168](https://github.com/orcher-io/orcher/issues/168)) ([79b971d](https://github.com/orcher-io/orcher/commit/79b971d43b6b8ebe1ca4d87725c880ea94d6a0a8))
* show a run that workers refuse as blocked, with why ([#189](https://github.com/orcher-io/orcher/issues/189)) ([09d2388](https://github.com/orcher-io/orcher/commit/09d2388804116d3fd342568e9a4fdbbc9e8cebb4))
* show who polls a task queue and what waits on it ([#195](https://github.com/orcher-io/orcher/issues/195)) ([da8908c](https://github.com/orcher-io/orcher/commit/da8908cdd0b95d7e4a8ab6ac44fd3fb50f9e7cf6))


### Bug Fixes

* keep a task's priority on the retry the engine schedules ([#178](https://github.com/orcher-io/orcher/issues/178)) ([e9e3af4](https://github.com/orcher-io/orcher/commit/e9e3af49ba31968df9d7b7c1c3809028b7f00273))


### Changes

* remove the unused tenancy module ([#188](https://github.com/orcher-io/orcher/issues/188)) ([e0bca13](https://github.com/orcher-io/orcher/commit/e0bca137739bb5ec3bce37492157fb4197c03655))

## [0.7.11](https://github.com/orcher-io/orcher/compare/v0.7.10...v0.7.11) (2026-12-18)


### Features

* **core:** release a dead worker's work 2s after its connection closes ([#138](https://github.com/orcher-io/orcher/issues/138)) ([dcb2f35](https://github.com/orcher-io/orcher/commit/dcb2f358267dff8a09f67ee3feecaad4183ea18b))


### Bug Fixes

* **core:** hand out at once a task a dead worker claimed but never started ([#142](https://github.com/orcher-io/orcher/issues/142)) ([040c804](https://github.com/orcher-io/orcher/commit/040c804ef252166afef2ae57e266ed216469278c))
* **core:** retry a crashed worker's task within 20s instead of 35s ([#137](https://github.com/orcher-io/orcher/issues/137)) ([f9981e4](https://github.com/orcher-io/orcher/commit/f9981e41773eddbc010269e6306f7904d1e662c0))
* **core:** take a task poll out of its queue's waiters when its wait ends ([#146](https://github.com/orcher-io/orcher/issues/146)) ([73045ad](https://github.com/orcher-io/orcher/commit/73045ad0596bac1622c88c2dc46101b9858a1f5d))
* **core:** wake the outbox processor when a task dispatch commits ([#153](https://github.com/orcher-io/orcher/issues/153)) ([8999822](https://github.com/orcher-io/orcher/commit/89998224504d98432d0365f0842dda61a97c1a84))
* **dispatch:** stop the task predictor growing with every completed task ([#140](https://github.com/orcher-io/orcher/issues/140)) ([076cfaf](https://github.com/orcher-io/orcher/commit/076cfaf64ea82da94d38f7d8a4b5537710502640))
* **storage:** wake a workflow parked on an outcome its activation never read ([#144](https://github.com/orcher-io/orcher/issues/144)) ([673469c](https://github.com/orcher-io/orcher/commit/673469cb5a62dd20d54d5089587deb339dc1aab4))


### Performance

* **core:** fire timers that fall due together concurrently ([#152](https://github.com/orcher-io/orcher/issues/152)) ([8fc51c6](https://github.com/orcher-io/orcher/commit/8fc51c634749fa7db45dec7483cbdd889c7a1fa9))
* **core:** schedule a completion's run of tasks in one transaction ([#148](https://github.com/orcher-io/orcher/issues/148)) ([ccfae3a](https://github.com/orcher-io/orcher/commit/ccfae3af2dfc7508244c8e2b85b2109a6c37df8b))
* **storage:** drop 21 indexes no query uses from the hot tables ([#154](https://github.com/orcher-io/orcher/issues/154)) ([88a34a3](https://github.com/orcher-io/orcher/commit/88a34a34e8dfe3dc1e07a3be5439a2a0aa1cc270))


### Changes

* **dispatch:** remove the poller affinity the journal holder replaces ([#115](https://github.com/orcher-io/orcher/issues/115)) ([d8b4b5d](https://github.com/orcher-io/orcher/commit/d8b4b5dfc874e38a15e5af151d78daa07ece853e))

## [0.7.10](https://github.com/orcher-io/orcher/compare/v0.7.9...v0.7.10) (2026-12-14)


### Features

* **image:** bundle dashboard 0.4.1 ([#124](https://github.com/orcher-io/orcher/issues/124)) ([bed0383](https://github.com/orcher-io/orcher/commit/bed0383de7ad08b5622f1925997f47ce2839762e))
* **server:** count executions per status ([#133](https://github.com/orcher-io/orcher/issues/133)) ([491b1d9](https://github.com/orcher-io/orcher/commit/491b1d91da1b8360bcd99c6e0782ac884606163d))
* **server:** search the execution list by name or id ([#131](https://github.com/orcher-io/orcher/issues/131)) ([e85e7d3](https://github.com/orcher-io/orcher/commit/e85e7d3b6b95a7ff46ed051f848c225d388ee366))


### Bug Fixes

* **core:** an actor instance's invokes and state writes are decided on its owner ([#114](https://github.com/orcher-io/orcher/issues/114)) ([04fbd36](https://github.com/orcher-io/orcher/commit/04fbd36a4083856907c8ca2b01f9f7ea461e7a68))
* **orchestrator:** exit cleanly when asked to stop ([#127](https://github.com/orcher-io/orcher/issues/127)) ([2e73817](https://github.com/orcher-io/orcher/commit/2e7381723c70cd81753a17fadf8c309f60a1f659))
* **orchestrator:** listen for stop signals before the servers start ([#128](https://github.com/orcher-io/orcher/issues/128)) ([0108f82](https://github.com/orcher-io/orcher/commit/0108f8202a78905a0ba2ddd8ca8b185c96828c67))
* **storage:** count only the runs since the time asked for ([#132](https://github.com/orcher-io/orcher/issues/132)) ([e9bdc26](https://github.com/orcher-io/orcher/commit/e9bdc265aa71df7c284dfda5ca15c66186aae207))


### Documentation

* fix stale versions, the examples tree and the delivery claim in the README ([#126](https://github.com/orcher-io/orcher/issues/126)) ([cac62ab](https://github.com/orcher-io/orcher/commit/cac62ab88b5f73c5f7adf30f2bef91d977a43eac))

## [0.7.9](https://github.com/orcher-io/orcher/compare/v0.7.8...v0.7.9) (2026-12-10)


### Features

* **image:** bundle dashboard 0.4.0 ([#106](https://github.com/orcher-io/orcher/issues/106)) ([4b817b0](https://github.com/orcher-io/orcher/commit/4b817b0c3535237ca66f2ad4091379f2801b7af8))


### Bug Fixes

* **core:** a schedule's overlap check finds runs on any database ([#109](https://github.com/orcher-io/orcher/issues/109)) ([519fbb7](https://github.com/orcher-io/orcher/commit/519fbb7cb9a82a8b45d3118f878a4cca6aa5560c))
* **core:** actor handler registrations are seen by every engine ([#111](https://github.com/orcher-io/orcher/issues/111)) ([bcc807c](https://github.com/orcher-io/orcher/commit/bcc807cb81dc84f5b00ed052d72606961b59ac31))
* **core:** an actor operation is run by a worker polling any engine ([#113](https://github.com/orcher-io/orcher/issues/113)) ([5e9fb78](https://github.com/orcher-io/orcher/commit/5e9fb781f190862fb03a93847e827897488a341a))
* **core:** renew a workflow claim while its activation runs ([#112](https://github.com/orcher-io/orcher/issues/112)) ([c5e6f98](https://github.com/orcher-io/orcher/commit/c5e6f986fb0e1387adec391daa273e879a73e157))
* **storage:** rows that name a run on another database are written ([#108](https://github.com/orcher-io/orcher/issues/108)) ([ffa80be](https://github.com/orcher-io/orcher/commit/ffa80becb07ce7bfa7d4e7b48b6b82752a5ebe65))

## [0.7.8](https://github.com/orcher-io/orcher/compare/v0.7.7...v0.7.8) (2026-11-29)


### Bug Fixes

* apply a schedule's overlap policy to the runs it started ([#103](https://github.com/orcher-io/orcher/issues/103)) ([2496b79](https://github.com/orcher-io/orcher/commit/2496b791e71f9bcf1d339b048f40a3cffe0b39dd)), closes [#46](https://github.com/orcher-io/orcher/issues/46)
* **core:** retry a failed timer fire after a backoff until it fires ([#102](https://github.com/orcher-io/orcher/issues/102)) ([c15950f](https://github.com/orcher-io/orcher/commit/c15950fd8c776f4c3373585a42b439b9d5683642))
* **orchestrator:** health reflects the database and the background loops ([#104](https://github.com/orcher-io/orcher/issues/104)) ([a8022f0](https://github.com/orcher-io/orcher/commit/a8022f0c54ce60194e40c56ccaf0ce2c74a964e8))

## [0.7.7](https://github.com/orcher-io/orcher/compare/v0.7.6...v0.7.7) (2026-11-28)


### Features

* **image:** bundle dashboard 0.3.0 ([#96](https://github.com/orcher-io/orcher/issues/96)) ([1e16c48](https://github.com/orcher-io/orcher/commit/1e16c488e40709a63aaadd13f27ca352c8a656c6)), closes [#94](https://github.com/orcher-io/orcher/issues/94)


### Bug Fixes

* **core:** a reset run takes the children its history started ([#101](https://github.com/orcher-io/orcher/issues/101)) ([ed7bb9c](https://github.com/orcher-io/orcher/commit/ed7bb9ca338bed7670b42807359148075a4aa123))
* **engine:** reset a run in one transaction ([#95](https://github.com/orcher-io/orcher/issues/95)) ([d0104a3](https://github.com/orcher-io/orcher/commit/d0104a3518059bce78c1fee64af54c3b7018f791))
* **orchestrator:** default omitted server, storage, logging, and health sections ([#81](https://github.com/orcher-io/orcher/issues/81)) ([#85](https://github.com/orcher-io/orcher/issues/85)) ([3475937](https://github.com/orcher-io/orcher/commit/34759372e018144593352e463dd9ab783c26f790))
* **workers:** age out workers that died before their first stored heartbeat ([#100](https://github.com/orcher-io/orcher/issues/100)) ([80adb4e](https://github.com/orcher-io/orcher/commit/80adb4e6a125c5fdeedc79520b0142af61b2c3a1))

## [0.7.6](https://github.com/orcher-io/orcher/compare/v0.7.5...v0.7.6) (2026-11-24)


### Features

* **rest:** return the workflow id with an execution ([#93](https://github.com/orcher-io/orcher/issues/93)) ([edef0ab](https://github.com/orcher-io/orcher/commit/edef0abb2a45fe01432b1fd32385bf4ee90fff53)), closes [#92](https://github.com/orcher-io/orcher/issues/92)


### Bug Fixes

* bring four doc examples up to date and check them in CI ([#88](https://github.com/orcher-io/orcher/issues/88)) ([#89](https://github.com/orcher-io/orcher/issues/89)) ([8041332](https://github.com/orcher-io/orcher/commit/8041332932257184fbd3ee2c6defa270d7b1b51c))


### Documentation

* say how to build the engine and run its tests ([#86](https://github.com/orcher-io/orcher/issues/86)) ([e8354ca](https://github.com/orcher-io/orcher/commit/e8354ca704206154c0fc72ae7d4eb12fd59d03c7)), closes [#83](https://github.com/orcher-io/orcher/issues/83)
* say what is expected of a pull request author ([#91](https://github.com/orcher-io/orcher/issues/91)) ([6fe7aa6](https://github.com/orcher-io/orcher/commit/6fe7aa6d96e6e5b1753f859913b51f72783e543d)), closes [#90](https://github.com/orcher-io/orcher/issues/90)
* wait for the engine before the README says it is ready ([#79](https://github.com/orcher-io/orcher/issues/79)) ([fcbd6f5](https://github.com/orcher-io/orcher/commit/fcbd6f50cbda82a44c406b67e103342eb8150d89)), closes [#78](https://github.com/orcher-io/orcher/issues/78)

## [0.7.5](https://github.com/orcher-io/orcher/compare/v0.7.4...v0.7.5) (2026-11-22)


### Bug Fixes

* **engine:** wake a workflow when a task it may be waiting on finishes ([#77](https://github.com/orcher-io/orcher/issues/77)) ([d32a4e8](https://github.com/orcher-io/orcher/commit/d32a4e83cf9c5745dfa0d40ac4d5e2ba6322285d))
* store a payload envelope the engine cannot read as it is ([#74](https://github.com/orcher-io/orcher/issues/74)) ([084d45e](https://github.com/orcher-io/orcher/commit/084d45e77154c974f993b453eb59a04d781e5bd7))


### Documentation

* link the documentation site from the README ([#71](https://github.com/orcher-io/orcher/issues/71)) ([f025258](https://github.com/orcher-io/orcher/commit/f025258ef8018e67b8f61adcf240ad9ed401ed15))

## [0.7.4](https://github.com/orcher-io/orcher/compare/v0.7.3...v0.7.4) (2026-11-21)


### Bug Fixes

* a cancelled timer stays cancelled ([55e7946](https://github.com/orcher-io/orcher/commit/55e79467bcff01acbebf63417dd2aba6179ce4c2)), closes [#52](https://github.com/orcher-io/orcher/issues/52)
* analyze the outbox after a thousand changes, whatever its size ([b9e14ee](https://github.com/orcher-io/orcher/commit/b9e14ee729ce753d8d5821ffdb3bc0425e1de377)), closes [#63](https://github.com/orcher-io/orcher/issues/63)
* keep the journals and retries of runs that have not ended ([871b484](https://github.com/orcher-io/orcher/commit/871b484744763d63117ec371d1cbbf3a1f6331e7)), closes [#44](https://github.com/orcher-io/orcher/issues/44)
* name a task's run by the workflow id its users know it by ([ce1c753](https://github.com/orcher-io/orcher/commit/ce1c753df2eda51ab06ceceb96efc2cd8fba2fdf)), closes [#56](https://github.com/orcher-io/orcher/issues/56)


### Documentation

* file the task poll id under the release after 0.7.3 ([1fff311](https://github.com/orcher-io/orcher/commit/1fff31175400fff3b17ccad91c905e61e7d64a9a))
* file the unreleased upgrade notes under 0.7.4 ([#68](https://github.com/orcher-io/orcher/issues/68)) ([413c53b](https://github.com/orcher-io/orcher/commit/413c53ba4a2eaa0305d6268fb299173619e6e4e7))

## [0.7.3](https://github.com/orcher-io/orcher/compare/v0.7.2...v0.7.3) (2026-11-18)


### Bug Fixes

* **ci:** stop scripts/ci.sh all at the first failing step ([defca8b](https://github.com/orcher-io/orcher/commit/defca8b3468563c914fe326b86dc99cde525427c))
* **ci:** stop scripts/ci.sh all at the first failing step ([369356a](https://github.com/orcher-io/orcher/commit/369356a4f0830200cf84beb89677e296c2b0b154))
* name a polled run by the workflow id clients know it by ([e0e5c9a](https://github.com/orcher-io/orcher/commit/e0e5c9a74c29d10e6b972b354114c94a77338448))
* name a polled run by the workflow id clients know it by ([f33c3c6](https://github.com/orcher-io/orcher/commit/f33c3c631bc90a55573473a279a8fe1bf4ef3747)), closes [#4](https://github.com/orcher-io/orcher/issues/4)

## [0.7.2](https://github.com/orcher-io/orcher/compare/v0.7.1...v0.7.2) (2026-11-15)


### Features

* report where the run's last applied activation read its journal to ([65c03fc](https://github.com/orcher-io/orcher/commit/65c03fc200f53cac413595859e82e9ae982a186c))


### Bug Fixes

* **common:** write whole microseconds to PostgreSQL exactly ([41e0889](https://github.com/orcher-io/orcher/commit/41e0889935662fac77e906defca94cde675fff27)), closes [#24](https://github.com/orcher-io/orcher/issues/24)
* **config:** refuse mTLS authentication that checks no client certificate ([55d6a28](https://github.com/orcher-io/orcher/commit/55d6a2820a97dd7ce30c5d127e4e2c984fd66a03))
* **dispatch:** answer a timed-out claim as UNAVAILABLE, with the time it waited ([44dda85](https://github.com/orcher-io/orcher/commit/44dda853f012df56515f4cba1d1f73287668e92d))
* **dispatch:** keep a wake-up that lands while a run waits in the prefetch buffer ([9d0a8f3](https://github.com/orcher-io/orcher/commit/9d0a8f37fd492ab806b12a333879a70ce25444e0))
* hold a child's workflow id in its namespace, as a top-level run's ([e339e07](https://github.com/orcher-io/orcher/commit/e339e070fcc99967849d573f96a5828ca4850c59)), closes [#14](https://github.com/orcher-io/orcher/issues/14)
* judge an activation in flight by its run's own task timeout ([32ce5a6](https://github.com/orcher-io/orcher/commit/32ce5a6cc73213506df1b46b321dfadbdc398b5e)), closes [#16](https://github.com/orcher-io/orcher/issues/16)
* stop reading a workflow's outbox backlog after every batch ([314c77a](https://github.com/orcher-io/orcher/commit/314c77a82f5cf8005bd8fd9a0790dfc5f9effad8)), closes [#21](https://github.com/orcher-io/orcher/issues/21)
* stop the tasks scheduled by activations that had not seen the cancel request ([9134746](https://github.com/orcher-io/orcher/commit/9134746a918bcd152f2b68b29e3cef633e747f87)), closes [#17](https://github.com/orcher-io/orcher/issues/17)
* **storage:** schedule a task by the database's clock ([9f43985](https://github.com/orcher-io/orcher/commit/9f43985558ae254427171ec03eeafc2728dc7206)), closes [#26](https://github.com/orcher-io/orcher/issues/26)

## [0.7.1](https://github.com/orcher-io/orcher/compare/v0.7.0...v0.7.1) (2026-11-13)


### Features

* **rest:** what the dashboard needs: reset, a status that names its namespace, an honest 401 ([f9991db](https://github.com/orcher-io/orcher/commit/f9991db7bb32b28875fa993dbee5a68e913b821a))
* **rest:** what the dashboard needs: reset, a status that names its namespace, an honest 401 ([509b3d7](https://github.com/orcher-io/orcher/commit/509b3d7541e776770525a44e99ac4323cbfe90fb))


### Bug Fixes

* **storage:** build on macOS again ([a83bec4](https://github.com/orcher-io/orcher/commit/a83bec45140e27ffd594943c33a6c40200018e18))
* **storage:** build on macOS again ([2d1613a](https://github.com/orcher-io/orcher/commit/2d1613afd923f0866d07e25b2fe7a5de93af1e08))
* **storage:** enable the uuid feature it uses instead of getting it from a removed dependency ([46b6380](https://github.com/orcher-io/orcher/commit/46b638094c763835d5c87bbcb021714ec2797288))


### Documentation

* a README in the family's design, with an engine banner ([127322a](https://github.com/orcher-io/orcher/commit/127322aeb05748edd0b80a458ba34218ac203fd3))
* a README in the family's design, with an engine banner ([33b46f4](https://github.com/orcher-io/orcher/commit/33b46f455854bd63abd746c48cd8bbbb886c5d2f))
* draw the architecture as an image that follows the theme ([386dafd](https://github.com/orcher-io/orcher/commit/386dafd5719f07acfc2cb72a1e5f3a9d3af185db))
* thinner lines in the architecture diagram ([797c43d](https://github.com/orcher-io/orcher/commit/797c43d4b769e46b6ac3752982e4dfeee3134677))

## 0.7.0 (2026-11-09)


### Features

* hold a resumed run for the worker process keeping its journal
* **image:** ship the dashboard in the engine image
* organization ids are tenancy keys the engine never looks up
* send a worker only the journal entries it does not hold
* serve the dashboard on the HTTP port
* tenancy is declared, never inferred from the account tables


### Bug Fixes

* **ci:** grant the release's image job what engine-image.yml asks for

## 0.6.2 (2026-11-06)


### Bug Fixes

* record a workflow's failure however long its error


### Documentation

* a short, true README per crate
* SECURITY.md, and a README that says what is true

## 0.6.1 (2026-11-03)


### Bug Fixes

* apply a workflow completion whole, whether or not its worker waits
* **dispatch:** a workflow poll hears a wake that lands while it claims

## 0.6.0 (2026-11-02)


### ⚠ BREAKING CHANGES

* the engine no longer starts when it would serve the API without authentication on an address other than loopback. Enable authentication (security.auth_mode, for example api-key), listen on 127.0.0.1, or set ORCHER_INSECURE=true. The container image listens on every interface, so a container run without authentication needs ORCHER_INSECURE=true.
* cancelling a workflow whose code has run, while no worker is serving it, no longer ends it at once; it ends when a worker picks it up or at its cleanup deadline. Terminate still stops a workflow immediately. Requires orcher-proto 0.2.
* move the CLI to orcher-io/cli

### Features

* accept tokens from an OpenID Connect identity provider
* **auth:** give API keys and tokens scopes, enforced per call
* **auth:** issue a deployment's first API key from the engine's command line
* **auth:** issue, list and revoke API keys through the engine's REST API
* bind a run's step-id scheme and history lineage at its first activation
* cancel every workflow through one path, whoever asks
* declare a deployment's tenancy instead of inferring it
* **engine:** delay a start's first activation, store its annotations, and answer a repeated request id with the run it made
* hand out up to k items in one workflow or task poll
* let a cancelled workflow clean up before it ends
* one authenticator for every API the engine serves
* record several running tasks' heartbeats in one call
* record step results as journal entries
* refuse to serve the API without authentication off loopback
* serve the REST API from the engine, behind its authentication


### Bug Fixes

* accept a timer that is already due when it is recorded
* answer a racing repeat of a start with the run its start made
* answer a result wait when the workflow timed out
* build the Rust benchmark worker from the sdk-rust examples
* connect the gateway to the orchestrator its flag names
* deliver every event through one path, and run batch send_event
* **dispatch:** claim a poll's own queue and settle a dispatch once its task is taken
* drop the Redis settings nothing reads
* end the tasks a finished run leaves scheduled
* enforce the run and task timeouts a workflow is started with
* **engine:** answer a result wait with the final outcome and count maximum_attempts from the first run
* **engine:** count a workflow activation's attempt from 1
* **engine:** deliver an event once per run and request id
* **engine:** read a run's log in write order and log its start once; guard task attempt numbering
* **engine:** store every start's run the same way, count task attempts from 1 with 0 unlimited, and describe a run's attempt
* filter a workflow listing by task queue
* **gateway:** remove the workflow event handler nothing feeds
* give every ended run the time it ended
* **grpc:** name a run the same way in every RPC
* hand a child's start to workers as the child's start
* hand a prefetched run only to a poll of the release it was bound to
* honour a workflow failure's non-retryable mark from protocol version 2
* keep a run's ending when a workflow cancels itself late
* log every engine crate, dispatch and events included
* never leave a prefetched activation claimed by nobody
* never record a negative step duration
* **outbox:** claim the processor's oldest ready rows, not one per workflow
* record a completed or cancelled task's input on its step
* refuse an ownerless API key on a deployment with organisations
* replay a cancelled task step to its workflow
* replay a failed task step with the failure type it recorded
* replay a task's floats with the bits the task returned
* report a task's terminal timeout to its workflow
* report every way a run ends over REST, and refuse an unknown status filter
* resolve a workflow's send-event target as every run reference is
* retry run timeouts and bound the run chain by the execution timeout
* run a REST batch cancel or terminate as its single-workflow call
* run the contract suite and the Rust examples from a fresh checkout
* say an API key or a token when a REST request has no credential
* start a workflow over REST through the engine alone
* start cron workflows and accept five-field cron expressions
* stop a cancelled workflow's queued tasks from starting
* tell a worker the retry policy its task was scheduled with
* tell a workflow its session is lost when the session's worker dies
* wake waiting workflow polls when a run starts


### Performance

* find a workflow id's latest run with one index probe
* keep per-task database work from growing with the run and the queue's churn
* write gRPC responses without waiting on Nagle's algorithm


### Documentation

* add upgrade notes for the changes since 0.5.5
* say restart-fresh in comments and upgrade notes


### Chores

* move the CLI to orcher-io/cli

## 0.5.5 (2026-10-04)


### Bug Fixes

* **engine:** hand a task out as the attempt it is, counted from 1

## 0.5.4 (2026-10-04)


### Bug Fixes

* **engine:** carry a task result once and refuse oversized payloads instead of looping

## 0.5.3 (2026-10-03)


### Bug Fixes

* **storage:** survive an additive migration under a running engine


### Documentation

* **licence:** name the contact for production-use permission

## 0.5.2 (2026-10-03)


### Bug Fixes

* **ci:** build and test on GitHub-hosted runners

## 0.5.1 (2026-10-02)


### Features

* **tasks:** time out a silent task by a default heartbeat timeout when its worker heartbeats on its own


### Bug Fixes

* **actors,tasks:** scope actor state by organization, honour reported non-retryable failures
* **dispatch:** recover lost wake-ups, keep long eager tasks with their worker, and settle matching rows
* **tasks:** never retry a failure its worker marks non-retryable
* **workers:** release a dead worker process's claims within seconds
* **workflows:** render workflow and execution ids one way, so a sent event reaches its target
* **workflows:** start a workflow id once while it is open, as its reuse policy allows

## 0.5.0 (2026-09-27)


### Features

* **workers:** let a worker hand back an activation and announce its shutdown, and claim work only within its organization

## 0.4.4 (2026-09-27)


### Bug Fixes

* **cluster:** release a dead engine's claims within seconds, not the claim timeout

## 0.4.3 (2026-09-26)


### Bug Fixes

* **tasks:** answer each task report once, for the attempt still running, and scope actor operations by organization

## 0.4.2 (2026-09-25)


### Bug Fixes

* **engine:** write a scheduled task and its dispatch together, and dispatch one left without

## 0.4.1 (2026-09-25)


### Bug Fixes

* **engine:** apply a workflow completion once, and only for the activation it answers

## 0.4.0 (2026-09-25)


### Features

* **cluster:** relay a workflow completion to the node that owns its shard


### Bug Fixes

* **children:** deliver a child's outcome to its real parent once, honour its retry policy and close policy
* **cli:** authenticate with ORCHER_API_KEY as documented
* **cluster:** publish a shard's fencing generation where its rows are written
* **dispatch:** keep worker capacity and registration sound across replicas
* **engine:** stop a lock held across an await from hanging the runtime, and shut down promptly
* **tasks:** record a task's failure or cancellation all at once

## 0.3.0 (2026-09-23)


### Features

* **security:** sign task tokens


### Bug Fixes

* **auth:** make acting for any organisation an explicit capability
* **children:** a refused start fails the parent, and a half-recorded start converges
* five silent failures in dispatch, timers, sessions and results
* **journal:** allocate event ids inside the insert, and tell a parent its child's outcome reliably
* **metrics:** one label set per metric, and count in-flight work from the database
* **migrations:** fail loudly instead of skipping
* never log a connection string's password
* **orchestrator:** fail startup when a server cannot bind, and exit if one dies
* **tenancy:** take a task's owner from its execution

## 0.2.9 (2026-09-23)


### Bug Fixes

* **tenancy:** give batch operations and release policy an owner

## 0.2.8 (2026-09-22)


### Bug Fixes

* **retries:** stop a stuck backlog from starving every new retry
* **tenancy:** scope the by-id paths that collection queries already scoped

## 0.2.7 (2026-09-20)


### Bug Fixes

* **execution:** say so when a completion cannot be read back

## 0.2.6 (2026-09-20)


### Bug Fixes

* **storage:** register the schedule migration so it runs

## 0.2.5 (2026-09-20)


### Bug Fixes

* **api:** refuse a workflow that belongs to someone else
* **batch:** a batch acts on one organisation's work

## 0.2.4 (2026-09-20)


### Bug Fixes

* **schedules:** a schedule name belongs to an organisation

## 0.2.3 (2026-09-20)


### Bug Fixes

* **api:** return only the caller's workers
* **api:** scope executions, schedules and namespaces to the caller
* **dispatch:** stop an unmatched release from costing a worker its capacity

## 0.2.2 (2026-09-19)


### Bug Fixes

* **dispatch:** stop a cancelled poll from costing a permit
* **workflows:** start a child where its parent runs

## 0.2.1 (2026-09-19)


### Bug Fixes

* **dispatch:** release the permit the poll actually took

## 0.2.0 (2026-09-19)


### Features

* bind a workflow execution to the code release that first ran it
* **cluster:** claim only the rows on shards this node owns
* **cluster:** complete shard_id coverage on task and dispatch rows
* **cluster:** contiguous shard ranges for claim-side ownership
* **cluster:** fence the remaining fenceable status writes
* **cluster:** fence the workflow write path against superseded owners
* **cluster:** live DB-backed membership view (DbCluster)
* **cluster:** live DB-backed membership view (DbCluster)
* **cluster:** MultiPoolRouter — shard ranges across databases
* **cluster:** MultiPoolRouter — shard ranges across databases
* **cluster:** namespace-aware placement (namespace → pool-set)
* **cluster:** shard hashing and HRW ownership
* **cluster:** populate shard_id so ownership can route on it
* **cluster:** shard-ownership runtime (held generations, lazy acquire)
* **cluster:** shard-ownership runtime (held generations, lazy acquire)
* **cluster:** ShardRouter seam + SinglePoolRouter (partitioned-persistence foundation)
* **cluster:** ShardRouter seam + SinglePoolRouter (v2 partitioned-persistence foundation)
* **cluster:** wire partitioned persistence across shard databases
* **core:** fence the workflow write path by shard ownership
* **core:** fence the workflow write path by shard ownership
* **core:** route the coordinator's per-shard reads (state reconstruction)
* **core:** route the coordinator's per-shard reads (state reconstruction)
* **core:** route the coordinator's per-shard write transactions
* **core:** route the coordinator's per-shard write transactions
* **core:** scatter-gather crash recovery across shard databases
* **core:** scatter-gather crash recovery across shard databases
* **dispatch:** observe task delivery path (sync_match vs claim)
* **dispatch:** observe task delivery path (sync_match vs claim)
* **engine:** wire matching delivery — transfer emitter + poll claim
* **example:** add a lean quickstart reference example
* **example:** add a lean quickstart reference example
* **executions:** record which organisation a workflow belongs to
* **executions:** scope execution reads to the calling organisation
* **grpc:** carry the calling tenant on outgoing workflow calls
* **grpc:** scope namespace resolution to the calling organisation
* **grpc:** send a configured API key on every outgoing call
* **grpc:** validate API keys against the api_keys table
* **migrate:** run migrations across shard databases
* **migrate:** run migrations across shard databases
* **orchestrator:** enable the matching layer by default
* **orchestrator:** opt-in cluster membership loop
* **orchestrator:** opt-in cluster membership loop
* **orchestrator:** run on PostgreSQL alone, without Redis
* **retries:** shard-route retry + timeout paths
* **retries:** shard-route workflow-level retry + cancel/heartbeat
* **retries:** workflow-level retry is opt-in (no retry by default)
* **server:** pluggable SecurityPolicy seam + hardening-header default
* **server:** pluggable SecurityPolicy seam with hardening-header default
* **storage:** ClaimScope seam, and group the shard seams under sharding/
* **storage:** cluster membership + shard fencing substrate (V028)
* **storage:** cluster membership + shard fencing substrate (V028)
* **storage:** co-locate a workflow whole state on its shard
* **storage:** matching store — delivery queue by (namespace, task_queue)
* **storage:** route the workflow ledger to its shard database
* **storage:** route workflow claims by the release an execution is bound to
* **versioning:** route new work to a current release, and unstick stalled runs


### Bug Fixes

* **bench:** make benchmark.sh port-configurable via ORCHER_SERVER_URL
* **benchmark:** make the local setup work as documented
* **benchmark:** repoint SDK paths to sibling repos after monorepo split
* **benchmark:** repoint SDK paths to sibling repos after monorepo split
* **ci:** make the engine release actually run
* **config:** tuning sections default when absent
* **deploy:** make the orchestrator read the mounted config
* **dispatch:** keep the claim on a workflow parked for an event
* **dispatch:** wake a parked poller on task dispatch (cut wake latency ~4-5x)
* **dispatch:** wake a parked poller on task dispatch (cut wake latency)
* **dispatch:** wake activity task pollers on transfer to matching
* **dispatch:** wake activity task pollers on transfer to matching
* **engine:** make journal event-id allocation + task completion race-free
* **engine:** make journal event-id allocation + task completion race-free
* **engine:** release workflow locks properly, and schedule a replayed timer once
* **examples:** repoint durable_execution SDK dep so benchmark.sh builds
* **examples:** repoint durable_execution SDK dep to the sibling sdk-rust crate
* **grpc:** read the tenant from one header name
* **grpc:** stop a cancellation overwriting a workflow that already finished
* **grpc:** unwrap Payload envelope on batch-start input
* **grpc:** unwrap Payload envelope on batch-start input
* **infra:** make the k8s deploy bundle deployable + HA, and test what we ship
* **infra:** make the k8s deploy bundle deployable + HA, and test what we ship
* make workflow reset work
* make workflow reset work
* **namespace:** scope namespaces to the calling organisation
* **orchestrator:** auto-enable matching layer for partitioned persistence
* **orchestrator:** auto-enable matching layer for partitioned persistence
* **orchestrator:** give the build a credential for the private proto crate
* **orchestrator:** make the Postgres pool size configurable
* **orchestrator:** make the Postgres pool size configurable (enables multi-node)
* refuse to start on a schema this build does not match
* **release:** let the workspace version move without breaking the build
* **retries:** workflow-level retry re-executes via a fresh successor
* **server:** clamp client-supplied pagination limit/offset
* **server:** clamp client-supplied pagination limit/offset
* **server:** correct status mapping + ISO-8601 timestamps
* **server:** correct status mapping + ISO-8601 timestamps
* **server:** honest status codes — batch 404→409, registry 400→501
* **server:** honest status codes (batch 404→409, registry 400→501)
* **server:** SSE stream closes on real status; reject invalid cron
* **server:** SSE stream closes on real status; reject invalid cron
* **server:** stop leaking internal errors; honest 503s
* **server:** stop leaking internal errors; honest 503s
* **storage:** comment-aware CONCURRENTLY detection + dollar-quote-aware statement splitter
* **storage:** make migration CONCURRENTLY detection comment-aware + splitter dollar-quote-aware
* **storage:** stop a batch status update overwriting a workflow that completed
* **tasks:** take the attempt number from the row that defines it
* **tenant:** read the prefixed organisation id the API hands out
* **timers:** wake the timer processor when a timer is scheduled
* **versioning:** carry the release pin onto a reset successor
* **worker:** record the registering caller's organisation
* **worker:** report a worker's real health and load
* **workflows:** honor the execution timeout a caller asks for


### Performance

* **engine:** batch workflow-execution logs via async writer
* **engine:** batch workflow-execution logs via async writer
* **engine:** cache namespace-existence checks + guard started_at write
* **engine:** cache namespace-existence checks + guard started_at write
* **engine:** collapse workflow completion into one atomic UPDATE
* **engine:** collapse workflow completion into one atomic UPDATE
* **grpc:** drop a per-completion outbox lookup that never matched
* **storage:** drop an unusable GIN and two duplicate indexes from outbox_queue
* **storage:** drop unused workflow_executions GIN indexes (V030)
* **storage:** drop unused workflow_executions GIN indexes (V030)
* **storage:** drop unused workflow_executions indexes (V029)
* **storage:** drop unused workflow_executions indexes (V029)
* **timers:** keep sub-second precision when waiting for the next timer


### Changes

* **cluster:** group store + fencing into concern folders
* **cluster:** group store + fencing into concern folders
* **cluster:** one definition of shard ownership
* **cluster:** split flat lib.rs into module layout
* **cluster:** split flat lib.rs into module layout
* **core:** remove the queue plumbing that could never be populated
* rename the conformance harness to contract
* **server:** delete dead middleware framework (-2.2k lines)
* **server:** delete dead middleware framework (-2.2k lines)


### Documentation

* stop listing Redis as a prerequisite
