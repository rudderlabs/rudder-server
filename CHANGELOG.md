# Changelog

## [1.98.0](https://github.com/rudderlabs/rudder-server/compare/v1.97.2...v1.98.0) (2026-12-30)


### Features

* **gateway:** block an event on chosen sources ([#7757](https://github.com/rudderlabs/rudder-server/issues/7757)) ([0dced1e](https://github.com/rudderlabs/rudder-server/commit/0dced1e04c14ce2727d2b34b6961daf191e69ced))
* read compressed partition migrations from etcd ([#7806](https://github.com/rudderlabs/rudder-server/issues/7806)) ([2482d48](https://github.com/rudderlabs/rudder-server/commit/2482d483736bb314a6dba8ba59ea806945b4d3d0))


### Bug Fixes

* **jobsdb:** jobs left behind in partition buffers after a migration ([#7823](https://github.com/rudderlabs/rudder-server/issues/7823)) ([12a17be](https://github.com/rudderlabs/rudder-server/commit/12a17bea691d28d4d80ea31d5f2595b822b8db43))
* rsources replication stops when a node returns with a new disk ([#7812](https://github.com/rudderlabs/rudder-server/issues/7812)) ([6d48b60](https://github.com/rudderlabs/rudder-server/commit/6d48b60510d2412c056c76c89d22fab32858f06c))
* validate eloqua custom object id ([#7813](https://github.com/rudderlabs/rudder-server/issues/7813)) ([0747f05](https://github.com/rudderlabs/rudder-server/commit/0747f0539c76b6a02a3b90af593c14ddce5010f0))
* **warehouse:** reject browser requests to the warehouse API ([#7814](https://github.com/rudderlabs/rudder-server/issues/7814)) ([732f5ab](https://github.com/rudderlabs/rudder-server/commit/732f5ab43150b32897e2afb62dda915871910f82))


### Miscellaneous

* remove unused dispatch-deploy-event-dev workflow ([#7809](https://github.com/rudderlabs/rudder-server/issues/7809)) ([142c0f6](https://github.com/rudderlabs/rudder-server/commit/142c0f67ebd90c229478f149648482cefcb61377))
* **tooling:** pull snowpipe clients test image from develop repository ([#7807](https://github.com/rudderlabs/rudder-server/issues/7807)) ([2b9ea08](https://github.com/rudderlabs/rudder-server/commit/2b9ea08c203959946de0e7c3d71b102aed97719e))

## [1.97.2](https://github.com/rudderlabs/rudder-server/compare/v1.97.1...v1.97.2) (2026-12-23)


### Bug Fixes

* **batchrouter:** upload file descriptor leak ([#7728](https://github.com/rudderlabs/rudder-server/issues/7728)) ([72eaf5c](https://github.com/rudderlabs/rudder-server/commit/72eaf5c7a7e1984b645d2e214d5bd63bdb956972))
* gateway enforces no suppressions for the first poll interval after start ([#7795](https://github.com/rudderlabs/rudder-server/issues/7795)) ([7e0eeca](https://github.com/rudderlabs/rudder-server/commit/7e0eecaaad70b0cb905745141a468167f5e27c4f))
* gateway fails to start when the suppression backup service is unavailable ([#7796](https://github.com/rudderlabs/rudder-server/issues/7796)) ([1a07211](https://github.com/rudderlabs/rudder-server/commit/1a07211110c82fc7ba41121cf0aeae45a760ec3b))
* gateway suppression logs name the wrong startup path and carry no durations ([#7797](https://github.com/rudderlabs/rudder-server/issues/7797)) ([98cf054](https://github.com/rudderlabs/rudder-server/commit/98cf0543c243f3ba3ce4697e902b5cabde177f3a))
* **gateway:** request_ip leaks across events in a batch ([#7642](https://github.com/rudderlabs/rudder-server/issues/7642)) ([7bec31b](https://github.com/rudderlabs/rudder-server/commit/7bec31b765d19169f7883d08216e566aa3a02e90))
* marketo bulk upload accepts any munchkin id ([#7782](https://github.com/rudderlabs/rudder-server/issues/7782)) ([e902354](https://github.com/rudderlabs/rudder-server/commit/e90235431959f19f71c0fe1237ab5ddc8016f603))
* pubsub events with invalid attributes are retried endlessly ([#7805](https://github.com/rudderlabs/rudder-server/issues/7805)) ([325cacd](https://github.com/rudderlabs/rudder-server/commit/325cacdbf62d62dd4b7570302ce4c541c4770934))
* redis destinations ignore blockPrivateIPs ([#7794](https://github.com/rudderlabs/rudder-server/issues/7794)) ([db5ea82](https://github.com/rudderlabs/rudder-server/commit/db5ea82a32080325d7952f9d381c9d7a6f7b67d1))
* **router:** data race on saveDestinationResponse ([#7726](https://github.com/rudderlabs/rudder-server/issues/7726)) ([5240ceb](https://github.com/rudderlabs/rudder-server/commit/5240ceb6e6bcf74dd394268ad4981c3f70ed0cad))
* **warehouse:** limit object storage credentials used in copy commands ([#7773](https://github.com/rudderlabs/rudder-server/issues/7773)) ([fd38ae2](https://github.com/rudderlabs/rudder-server/commit/fd38ae2e50f80df16184d59a3d2a8b503651b3dd))
* **warehouse:** validation returns raw connection errors and token_uri is not checked ([#7786](https://github.com/rudderlabs/rudder-server/issues/7786)) ([0ca8493](https://github.com/rudderlabs/rudder-server/commit/0ca84937a84346af23d0330ff87cf958da533105))
* **warehouse:** warehouse connections can reach private IPs ([#7780](https://github.com/rudderlabs/rudder-server/issues/7780)) ([4014ff6](https://github.com/rudderlabs/rudder-server/commit/4014ff6dfc066f6ac50a7a3e1d76c526ca95679d))


### Miscellaneous

* **deps:** bump the actions group across 1 directory with 2 updates ([#7784](https://github.com/rudderlabs/rudder-server/issues/7784)) ([1c40d43](https://github.com/rudderlabs/rudder-server/commit/1c40d43f633c3c5cf79e1b18a3656b513579c4c1))
* **deps:** bump the frequent group across 1 directory with 3 updates ([#7783](https://github.com/rudderlabs/rudder-server/issues/7783)) ([4940e42](https://github.com/rudderlabs/rudder-server/commit/4940e425c526592a8bdf813a5c5c23d7df83ffc0))
* **deps:** bump the go-deps group across 1 directory with 18 updates ([#7800](https://github.com/rudderlabs/rudder-server/issues/7800)) ([ce51660](https://github.com/rudderlabs/rudder-server/commit/ce516601a88cb0df1df1f4a1972401e7b1c94261))
* **gateway:** remove stale blank-body TODO in webhook batcher ([#7791](https://github.com/rudderlabs/rudder-server/issues/7791)) ([12728ad](https://github.com/rudderlabs/rudder-server/commit/12728ad5c05436faa470359d9e914f786a1d7243))
* remove server mode switching ([#7792](https://github.com/rudderlabs/rudder-server/issues/7792)) ([5894670](https://github.com/rudderlabs/rudder-server/commit/5894670517191716449eddea23626710ae84aebe))
* **router:** cache per-job stats measurements ([#7583](https://github.com/rudderlabs/rudder-server/issues/7583)) ([c8dc21b](https://github.com/rudderlabs/rudder-server/commit/c8dc21bdb6b87bf622c459d444eeaf3b9c0d826c))


### Documentation

* refresh readme branding and visuals ([#7616](https://github.com/rudderlabs/rudder-server/issues/7616)) ([a2ea9fe](https://github.com/rudderlabs/rudder-server/commit/a2ea9fe60cefeadff6b13713ff9965670b91fb00))

## [1.97.1](https://github.com/rudderlabs/rudder-server/compare/v1.97.0...v1.97.1) (2026-12-18)


### Bug Fixes

* **batchrouter:** read salesforce bulk instance URL from account options ([#7754](https://github.com/rudderlabs/rudder-server/issues/7754)) ([a5e0d2a](https://github.com/rudderlabs/rudder-server/commit/a5e0d2a724ddbb95adbc4b19ad2ac770d2e847c3))
* **gateway:** request bodies of unbounded nesting depth are accepted ([#7775](https://github.com/rudderlabs/rudder-server/issues/7775)) ([4d845b5](https://github.com/rudderlabs/rudder-server/commit/4d845b5d47b2ae2bb3c22fa70682645367205d18))
* idle etcd watches fail with "required revision has been compacted" after a reconnect ([#7766](https://github.com/rudderlabs/rudder-server/issues/7766)) ([c6d8928](https://github.com/rudderlabs/rudder-server/commit/c6d8928ef96e9d16bfc7557abae0f9a9f2b80f53))
* reporting misses the first backend config after shutdown starts ([#7765](https://github.com/rudderlabs/rudder-server/issues/7765)) ([ec0898e](https://github.com/rudderlabs/rudder-server/commit/ec0898e84bf3513749f171f15d36581ae2629d78))
* validate warehouse local file paths ([#7760](https://github.com/rudderlabs/rudder-server/issues/7760)) ([be08a15](https://github.com/rudderlabs/rudder-server/commit/be08a1555337179fc2dc051ad3fc2ce03c0f9b3c))
* **warehouse:** authenticate the staging file API ([#7772](https://github.com/rudderlabs/rudder-server/issues/7772)) ([d7c448b](https://github.com/rudderlabs/rudder-server/commit/d7c448b13b75a4b3c7ba4f0fecc1dddc112be4d9))
* **warehouse:** clean up leftover slave temp files and release table locks on error ([#7769](https://github.com/rudderlabs/rudder-server/issues/7769)) ([e6bc10d](https://github.com/rudderlabs/rudder-server/commit/e6bc10d4680e0e44b3f1b35984e4b60e007bb12f))
* **warehouse:** keep datalake load file names the same across retries ([#7774](https://github.com/rudderlabs/rudder-server/issues/7774)) ([ae121ce](https://github.com/rudderlabs/rudder-server/commit/ae121ce23b3e74a7dd42ec4045894ac823cc8a37))
* **warehouse:** stop losing rows when a slave job or load file close fails ([#7771](https://github.com/rudderlabs/rudder-server/issues/7771)) ([147179e](https://github.com/rudderlabs/rudder-server/commit/147179eea9a0f4cd45c0f7ebde23d808ea361533))


### Miscellaneous

* bump bing-ads-go-sdk to v0.3.2 ([#7755](https://github.com/rudderlabs/rudder-server/issues/7755)) ([cf8de0f](https://github.com/rudderlabs/rudder-server/commit/cf8de0f6b1184c608e958058b8c0895c6826d462))
* **deps:** bump github.com/aliyun/aliyun-odps-go-sdk from 0.4.26 to 1.0.0 ([#7723](https://github.com/rudderlabs/rudder-server/issues/7723)) ([edba1ad](https://github.com/rudderlabs/rudder-server/commit/edba1ad3059b6d518ad2f12f769b08fc1b01def5))
* **deps:** bump the docker-deps group across 3 directories with 3 updates ([#7756](https://github.com/rudderlabs/rudder-server/issues/7756)) ([49ec832](https://github.com/rudderlabs/rudder-server/commit/49ec83293cd907931770574bfda290284d57670d))
* **gateway:** webhook test expects rudderId from an untrimmed userId ([#7768](https://github.com/rudderlabs/rudder-server/issues/7768)) ([d6e09fa](https://github.com/rudderlabs/rudder-server/commit/d6e09fa90493ba86dbbd460632a65903512795ac))

## [1.97.0](https://github.com/rudderlabs/rudder-server/compare/v1.96.0...v1.97.0) (2026-12-15)


### Features

* **batchrouter:** async workers are the only path for async destinations ([#7714](https://github.com/rudderlabs/rudder-server/issues/7714)) ([7aa2fcd](https://github.com/rudderlabs/rudder-server/commit/7aa2fcdbc6fc76721b24241a98568969b5436e54))
* **batchrouter:** keep async job payloads on disk while imports run ([#7700](https://github.com/rudderlabs/rudder-server/issues/7700)) ([1ef0ffa](https://github.com/rudderlabs/rudder-server/commit/1ef0ffa21477e8ab32a0655ee0cd7d6c5b947101))
* **batchrouter:** prefetch the next async batch while the current one is in flight ([#7732](https://github.com/rudderlabs/rudder-server/issues/7732)) ([e5da951](https://github.com/rudderlabs/rudder-server/commit/e5da9514ce2a21224069c2b033e56bc05e17a2fd))
* kafka destinations negotiate TLS 1.3 and can require TLS 1.2 ([#7719](https://github.com/rudderlabs/rudder-server/issues/7719)) ([c7f8f13](https://github.com/rudderlabs/rudder-server/commit/c7f8f13d968cbb5ed6bc35797643bc2aab18ccbf))


### Bug Fixes

* **gateway:** add no CORS headers to the internal routes and reject browser requests to them ([#7711](https://github.com/rudderlabs/rudder-server/issues/7711)) ([662a72c](https://github.com/rudderlabs/rudder-server/commit/662a72ca2b536d52bcdca5cb88cd7881f1ccdc2a))
* reuse IRSA credentials across AWS configs ([#7735](https://github.com/rudderlabs/rudder-server/issues/7735)) ([1bbd817](https://github.com/rudderlabs/rudder-server/commit/1bbd8174ada203963bab60063c86216ceee9d12f))
* **warehouse:** resolve validation ssh tunnel key by workspace ([#7725](https://github.com/rudderlabs/rudder-server/issues/7725)) ([4152994](https://github.com/rudderlabs/rudder-server/commit/415299450a5fb49e51c581e3974e5cf1a6417d17))


### Miscellaneous

* **batchrouter:** name the async upload input and document its fields ([#7716](https://github.com/rudderlabs/rudder-server/issues/7716)) ([2df73e2](https://github.com/rudderlabs/rudder-server/commit/2df73e21230fafa466ec8bc7a4906e3c43852b92))
* bump rudder-go-kit to v0.91.1, sqlconnect-go to v1.38.4, parquet-go to v0.0.5, and migrate sqltunnels and compose-test ([#7750](https://github.com/rudderlabs/rudder-server/issues/7750)) ([c68087a](https://github.com/rudderlabs/rudder-server/commit/c68087a4699869b7213ac509a31accc2e61d2030))
* **ci:** remove pr-description-enforcer workflow ([#7734](https://github.com/rudderlabs/rudder-server/issues/7734)) ([e1a7f65](https://github.com/rudderlabs/rudder-server/commit/e1a7f65461a048541faa8b73f36135a0c3db50c4))
* **deps:** bump amannn/action-semantic-pull-request from 6.1.3 to 6.1.4 ([#7697](https://github.com/rudderlabs/rudder-server/issues/7697)) ([dd1723b](https://github.com/rudderlabs/rudder-server/commit/dd1723b29eafa9d14ce92b58123b03fb21f93d7e))
* **deps:** bump aws-actions/configure-aws-credentials from 6.3.0 to 6.3.1 ([#7696](https://github.com/rudderlabs/rudder-server/issues/7696)) ([55c0616](https://github.com/rudderlabs/rudder-server/commit/55c0616d89b743552ddbf78d22ebb4ccf8d0aa59))
* **deps:** bump aws-actions/configure-aws-credentials from 6.3.1 to 6.3.2 ([#7721](https://github.com/rudderlabs/rudder-server/issues/7721)) ([812e762](https://github.com/rudderlabs/rudder-server/commit/812e7622c3343c00ac1c5cf3b3996b278dddb62f))
* **deps:** bump cloud.google.com/go/bigquery from 1.86.3 to 1.86.4 in the frequent group across 1 directory ([#7676](https://github.com/rudderlabs/rudder-server/issues/7676)) ([fb51eef](https://github.com/rudderlabs/rudder-server/commit/fb51eefd0377bfa0b0303637f73157930e609bf3))
* **deps:** bump github.com/olekukonko/tablewriter from 0.0.5 to 1.1.5 ([#7530](https://github.com/rudderlabs/rudder-server/issues/7530)) ([713a664](https://github.com/rudderlabs/rudder-server/commit/713a6641363e807b81bd213e55c359693384e215))
* **deps:** bump github.com/trinodb/trino-go-client from 0.333.0 to 1.6.0 ([#7644](https://github.com/rudderlabs/rudder-server/issues/7644)) ([4244640](https://github.com/rudderlabs/rudder-server/commit/4244640ede4762bdf48ef55edfbda2e9d242caa0))
* **deps:** bump rudderlabs/build-scan-push-action from 2.4.0 to 2.5.0 ([#7720](https://github.com/rudderlabs/rudder-server/issues/7720)) ([153f9f6](https://github.com/rudderlabs/rudder-server/commit/153f9f6d02483e9899914a5a56575326d1bfea1a))
* **deps:** bump step-security/harden-runner from 2.23.0 to 2.24.0 ([#7730](https://github.com/rudderlabs/rudder-server/issues/7730)) ([b1608c4](https://github.com/rudderlabs/rudder-server/commit/b1608c4278e1f483c5ac2bd642a17b24b3ba13a8))
* **deps:** bump the go-deps group across 1 directory with 16 updates ([#7731](https://github.com/rudderlabs/rudder-server/issues/7731)) ([ff08254](https://github.com/rudderlabs/rudder-server/commit/ff0825454dd20a22210f1b0b404f98f22698104e))
* **deps:** bump the go-deps group across 1 directory with 23 updates ([#7718](https://github.com/rudderlabs/rudder-server/issues/7718)) ([a12bec1](https://github.com/rudderlabs/rudder-server/commit/a12bec1f30d50065105ac5456848e4f9801d0058))
* **jobsdb:** turn off postgres jit for jobsdb queries ([#7733](https://github.com/rudderlabs/rudder-server/issues/7733)) ([7799550](https://github.com/rudderlabs/rudder-server/commit/77995502ed452843db50e3ceadeb62c741ad4d4b))
* remove ALL-labelled series from jobsdb pending events count ([#7712](https://github.com/rudderlabs/rudder-server/issues/7712)) ([1899e09](https://github.com/rudderlabs/rudder-server/commit/1899e09335fce7dd3473c7f499acded914cbb479))
* **warehouse:** bump sqlconnect-go to v1.38.3 ([#7701](https://github.com/rudderlabs/rudder-server/issues/7701)) ([8a4bb0c](https://github.com/rudderlabs/rudder-server/commit/8a4bb0c63b3bcbd618e4596567fed3ff0a1cc1a7))
* **warehouse:** run the ClickHouse TLS and cluster tests on the go-kit resource ([#7486](https://github.com/rudderlabs/rudder-server/issues/7486)) ([be31912](https://github.com/rudderlabs/rudder-server/commit/be319129a22498c154e59d8f345aed5c870a5fbe))

## [1.96.0](https://github.com/rudderlabs/rudder-server/compare/v1.95.0...v1.96.0) (2026-12-09)


### Features

* **processor:** send tracking plan validation to its own transformer url ([#7698](https://github.com/rudderlabs/rudder-server/issues/7698)) ([b94bd91](https://github.com/rudderlabs/rudder-server/commit/b94bd91bf26a3286dcf2fe75e935f5d7d0be62fa))


### Bug Fixes

* pickup lag counts replayed events ([#7703](https://github.com/rudderlabs/rudder-server/issues/7703)) ([82c1971](https://github.com/rudderlabs/rudder-server/commit/82c197125b985a0e5c6cd74df81b73de99aa2175))
* **router:** concurrent map access in custom destination manager ([#7699](https://github.com/rudderlabs/rudder-server/issues/7699)) ([887a188](https://github.com/rudderlabs/rudder-server/commit/887a188b4c9500947fefa114d8faca6deab71c80))


### Miscellaneous

* move to Go 1.27.5 for the December Go security release ([#7708](https://github.com/rudderlabs/rudder-server/issues/7708)) ([f924c68](https://github.com/rudderlabs/rudder-server/commit/f924c6859291a2d5edf8b1e707bc7f7548bbd292))
* **processor:** drop the tracking plan validation startup log ([#7710](https://github.com/rudderlabs/rudder-server/issues/7710)) ([c9abbb4](https://github.com/rudderlabs/rudder-server/commit/c9abbb46eb389001aa618d39f15d0839b1ab6c98))
* **warehouse:** bump sqlconnect-go to v1.38.2 ([#7645](https://github.com/rudderlabs/rudder-server/issues/7645)) ([03d1714](https://github.com/rudderlabs/rudder-server/commit/03d1714391f548f1a3c51f2e10bcd6a2e9bb54fd))

## [1.95.0](https://github.com/rudderlabs/rudder-server/compare/v1.94.4...v1.95.0) (2026-12-07)


### Features

* **batchrouter:** async workers for async destinations ([#7595](https://github.com/rudderlabs/rudder-server/issues/7595)) ([6194d76](https://github.com/rudderlabs/rudder-server/commit/6194d76adbdb29ae4f4c133804d4e82e0dc0ac88))
* **destination:** add workload identity federation to google pubsub ([#7657](https://github.com/rudderlabs/rudder-server/issues/7657)) ([4790fb8](https://github.com/rudderlabs/rudder-server/commit/4790fb8fa5958648fd081451f994d5ed09d5440c))
* optional compression for schema forwarder pulsar messages ([#7671](https://github.com/rudderlabs/rudder-server/issues/7671)) ([28b44ae](https://github.com/rudderlabs/rudder-server/commit/28b44ae16a637decbe5bdedb5550c29c515e1081))


### Bug Fixes

* **batchrouter:** bound snowpipe streaming info log volume ([#7627](https://github.com/rudderlabs/rudder-server/issues/7627)) ([cb3bff2](https://github.com/rudderlabs/rudder-server/commit/cb3bff2e87b2449e16c8cc839d185bdf2e469dc5))
* **batchrouter:** bound snowpipe streaming info log volume ([#7627](https://github.com/rudderlabs/rudder-server/issues/7627)) ([7d88e72](https://github.com/rudderlabs/rudder-server/commit/7d88e72876bec84344367eae6a916ba792edfd6f))
* **batchrouter:** post snowpipe bulk status ([#7628](https://github.com/rudderlabs/rudder-server/issues/7628)) ([cb3bff2](https://github.com/rudderlabs/rudder-server/commit/cb3bff2e87b2449e16c8cc839d185bdf2e469dc5))
* **batchrouter:** post snowpipe bulk status ([#7628](https://github.com/rudderlabs/rudder-server/issues/7628)) ([1d37279](https://github.com/rudderlabs/rudder-server/commit/1d372795bf64148f3a54be3ec4a740107c98e77e))
* bqstream token requests ignore the private IP block ([#7667](https://github.com/rudderlabs/rudder-server/issues/7667)) ([486f061](https://github.com/rudderlabs/rudder-server/commit/486f0611245822b67fd9199486bda58b87005adf))
* **core:** correct readme claims and compose example ([#7656](https://github.com/rudderlabs/rudder-server/issues/7656)) ([816df19](https://github.com/rudderlabs/rudder-server/commit/816df1996b6802149de5702fa14a3a1fb5dffdf0))
* destination configs can set test-only client settings ([#7682](https://github.com/rudderlabs/rudder-server/issues/7682)) ([94b7e9c](https://github.com/rudderlabs/rudder-server/commit/94b7e9cd0ec649b7376a41e0f51513268a19bf82))
* kafka and sftp destinations ignore blockPrivateIPs ([#7681](https://github.com/rudderlabs/rudder-server/issues/7681)) ([86bbe9d](https://github.com/rudderlabs/rudder-server/commit/86bbe9dffc45019dce21ae20dc21ad2d95296d46))
* kafka destinations open ssh tunnels without an opt-in ([#7678](https://github.com/rudderlabs/rudder-server/issues/7678)) ([8f74926](https://github.com/rudderlabs/rudder-server/commit/8f7492679c96977d32fc3284549f384e15cce830))
* limit builds workflow OIDC permission to the ECR jobs ([#7675](https://github.com/rudderlabs/rudder-server/issues/7675)) ([ce85351](https://github.com/rudderlabs/rudder-server/commit/ce853519cbcb5e3a0403b2a52219eccb4b78cd94))
* object storage destinations can connect to private IPs ([#7684](https://github.com/rudderlabs/rudder-server/issues/7684)) ([e70f07d](https://github.com/rudderlabs/rudder-server/commit/e70f07d639d4bbf9e7389a675af6236cef8533c8))
* **router:** batching destinations stuck at a buffer of one job ([#7652](https://github.com/rudderlabs/rudder-server/issues/7652)) ([fb26203](https://github.com/rudderlabs/rudder-server/commit/fb262038cace7b3fd0f1bb9c473b199befcdd343))
* streammanager clients ignore the private IP block ([#7664](https://github.com/rudderlabs/rudder-server/issues/7664)) ([2c1ced3](https://github.com/rudderlabs/rudder-server/commit/2c1ced3716ff475e364774b7110aaf90c0589a1f))
* **warehouse:** bound parquet queue for empty cells ([#7634](https://github.com/rudderlabs/rudder-server/issues/7634)) ([0ba01aa](https://github.com/rudderlabs/rudder-server/commit/0ba01aae98f33e17c36e219ecf6dc20d0af0d1a1))
* **warehouse:** create snowflake iceberg int columns as number(19,0) ([#7688](https://github.com/rudderlabs/rudder-server/issues/7688)) ([b0510a7](https://github.com/rudderlabs/rudder-server/commit/b0510a7225adc8a96993006cf076ef14fa56f53e))
* **warehouse:** reject unsupported destination types in validations ([#7668](https://github.com/rudderlabs/rudder-server/issues/7668)) ([ef52030](https://github.com/rudderlabs/rudder-server/commit/ef520307a0244e34e3d96662e6fa037e3b0d2165))
* **warehouse:** use query parameters for load files metadata ([#7669](https://github.com/rudderlabs/rudder-server/issues/7669)) ([ef52030](https://github.com/rudderlabs/rudder-server/commit/ef520307a0244e34e3d96662e6fa037e3b0d2165))


### Miscellaneous

* bump rudder-go-kit to v0.86.1 ([#7661](https://github.com/rudderlabs/rudder-server/issues/7661)) ([75caa52](https://github.com/rudderlabs/rudder-server/commit/75caa521ff9028d01bd7bbbd11360745fdaa2a8d))
* **ci:** remove codecov.yml ([#7635](https://github.com/rudderlabs/rudder-server/issues/7635)) ([f3e6581](https://github.com/rudderlabs/rudder-server/commit/f3e65813229f323cd7f5926d41096a140c7fe040))
* **deps:** bump actions/create-github-app-token from 3.3.0 to 3.4.0 ([#7658](https://github.com/rudderlabs/rudder-server/issues/7658)) ([aad6368](https://github.com/rudderlabs/rudder-server/commit/aad63688e214af10ac9abd3f13182d391335f0aa))
* **deps:** bump actions/setup-go from 7.0.0 to 7.1.0 ([#7646](https://github.com/rudderlabs/rudder-server/issues/7646)) ([753c177](https://github.com/rudderlabs/rudder-server/commit/753c17798b59a4960918ea4963223b317e317943))
* **deps:** bump amannn/action-semantic-pull-request from 6.1.1 to 6.1.3 ([#7660](https://github.com/rudderlabs/rudder-server/issues/7660)) ([31792fc](https://github.com/rudderlabs/rudder-server/commit/31792fc84b5f153e9950fa902b02a23a495c3591))
* **deps:** bump aws-actions/amazon-ecr-login from 2.1.7 to 2.2.0 ([#7649](https://github.com/rudderlabs/rudder-server/issues/7649)) ([754b6f1](https://github.com/rudderlabs/rudder-server/commit/754b6f1e2771e4aa0b4f91eb01d1249932292977))
* **deps:** bump docker/login-action from 4.6.0 to 4.8.0 ([#7607](https://github.com/rudderlabs/rudder-server/issues/7607)) ([82b9ca8](https://github.com/rudderlabs/rudder-server/commit/82b9ca8165ea0a3580dda8e8d1fc1790f7af5f09))
* **deps:** bump slackapi/slack-github-action from 4.0.0 to 4.1.0 ([#7659](https://github.com/rudderlabs/rudder-server/issues/7659)) ([fd7966f](https://github.com/rudderlabs/rudder-server/commit/fd7966fe47ee276b31828b799f00f885406de98b))
* **deps:** bump step-security/harden-runner from 2.22.2 to 2.23.0 ([#7650](https://github.com/rudderlabs/rudder-server/issues/7650)) ([b48af73](https://github.com/rudderlabs/rudder-server/commit/b48af73df1086fbd6355e642b6606fc8822cfe64))
* **deps:** bump the frequent group across 1 directory with 5 updates ([#7643](https://github.com/rudderlabs/rudder-server/issues/7643)) ([e7b6194](https://github.com/rudderlabs/rudder-server/commit/e7b61949e219f61b429a72ee1c8452bcfaac83a8))
* release 1.94.0 ([#7630](https://github.com/rudderlabs/rudder-server/issues/7630)) ([2adec7f](https://github.com/rudderlabs/rudder-server/commit/2adec7feef53d0ab2f81251c8e2385f4ad5b2f88))
* release from master with release-please v5 ([#7686](https://github.com/rudderlabs/rudder-server/issues/7686)) ([91f43bc](https://github.com/rudderlabs/rudder-server/commit/91f43bcf31520314c2e79ed72f7e21f2ea0794aa))
* **router:** enable reporting sample event masking by default ([#7639](https://github.com/rudderlabs/rudder-server/issues/7639)) ([65db8ff](https://github.com/rudderlabs/rudder-server/commit/65db8ffb4ff62bc6d9b20c7675d31e189c8a74e3))
* **warehouse:** enable maxcompute integration tests ([#7685](https://github.com/rudderlabs/rudder-server/issues/7685)) ([7c3b5ec](https://github.com/rudderlabs/rudder-server/commit/7c3b5ecf12f3d0bb04704b531d6b61a7f122bd7c))


### Documentation

* **core:** clarify server licence and self-hosting in readme ([#7655](https://github.com/rudderlabs/rudder-server/issues/7655)) ([c4c946f](https://github.com/rudderlabs/rudder-server/commit/c4c946f79e6ac85b121429bd2441744f71d5e74e))

## [1.94.4](https://github.com/rudderlabs/rudder-server/compare/v1.94.3...v1.94.4) (2026-12-04)


### Bug Fixes

* **warehouse:** create snowflake iceberg int columns as number(19,0) ([#7688](https://github.com/rudderlabs/rudder-server/issues/7688)) ([81bc932](https://github.com/rudderlabs/rudder-server/commit/81bc932c39a7074973df3eecafeb4702b9b6f1cb))

## [1.94.3](https://github.com/rudderlabs/rudder-server/compare/v1.94.2...v1.94.3) (2026-12-03)


### Bug Fixes

* kafka destinations open ssh tunnels without an opt-in ([#7678](https://github.com/rudderlabs/rudder-server/issues/7678)) ([9bbdfad](https://github.com/rudderlabs/rudder-server/commit/9bbdfad995780f3ea78721fbf7905da11c86523c))

## [1.94.2](https://github.com/rudderlabs/rudder-server/compare/v1.94.1...v1.94.2) (2026-12-03)


### Bug Fixes

* **warehouse:** reject unsupported destination types in validations ([#7668](https://github.com/rudderlabs/rudder-server/issues/7668)) ([7c93bba](https://github.com/rudderlabs/rudder-server/commit/7c93bba34ced49774ac2e8801e734799d12e49cd))
* **warehouse:** use query parameters for load files metadata ([#7669](https://github.com/rudderlabs/rudder-server/issues/7669)) ([f236974](https://github.com/rudderlabs/rudder-server/commit/f2369746146e101196b0a163568cfa0afca34977))

## [1.94.1](https://github.com/rudderlabs/rudder-server/compare/v1.94.0...v1.94.1) (2026-12-02)


### Bug Fixes

* streammanager clients ignore the private IP block ([#7664](https://github.com/rudderlabs/rudder-server/issues/7664)) ([5c73416](https://github.com/rudderlabs/rudder-server/commit/5c73416e30eee5a2cc74a914899778789e2f8ac4))

## [1.94.0](https://github.com/rudderlabs/rudder-server/compare/v1.93.0...v1.94.0) (2026-11-23)


### Features

* **batchrouter:** store async import IDs once per import ([#7622](https://github.com/rudderlabs/rudder-server/issues/7622)) ([28e2625](https://github.com/rudderlabs/rudder-server/commit/28e262579b27bf001595ef264f7a73d996f1e605))
* collapse array indices in event schemas ([#7589](https://github.com/rudderlabs/rudder-server/issues/7589)) ([c86a63d](https://github.com/rudderlabs/rudder-server/commit/c86a63d2a0fa9af9c90bb829293e4d73305445ef))
* **jobsdb:** persisted read cursors for skipping datasets without pending jobs ([#7553](https://github.com/rudderlabs/rudder-server/issues/7553)) ([e8fbcef](https://github.com/rudderlabs/rudder-server/commit/e8fbcefd17446aacbf0671cf4355e36f34aa1437))
* optionally send a workload identity token on namespace config requests ([#7610](https://github.com/rudderlabs/rudder-server/issues/7610)) ([f8c6f0c](https://github.com/rudderlabs/rudder-server/commit/f8c6f0c9721462b7fe0428cb3ba63a4517465af3))
* **router:** measure native gzip delivery compression ([#7611](https://github.com/rudderlabs/rudder-server/issues/7611)) ([a2070a0](https://github.com/rudderlabs/rudder-server/commit/a2070a095c0b93c33041aac70ca8bf47ec17fda6))
* select SOAP or REST for Bing Ads bulk uploads with a config flag ([#7603](https://github.com/rudderlabs/rudder-server/issues/7603)) ([1c2c622](https://github.com/rudderlabs/rudder-server/commit/1c2c622f9c87afaa82f9924dbc8e5c5f5c762d3a))
* send the dataplane identity token on the cp-router handshake (SEC-462) ([#7625](https://github.com/rudderlabs/rudder-server/issues/7625)) ([435c7cc](https://github.com/rudderlabs/rudder-server/commit/435c7cc7b54faa458a16656bce9755bc3b377540))
* **warehouse:** make parquet page size reloadable ([#7614](https://github.com/rudderlabs/rudder-server/issues/7614)) ([468911a](https://github.com/rudderlabs/rudder-server/commit/468911ac1e1fa7bee6d21a14ab51ee147b22a2a5))


### Bug Fixes

* **batchrouter:** persist bulk upload result correlation ([#7601](https://github.com/rudderlabs/rudder-server/issues/7601)) ([6dff0cd](https://github.com/rudderlabs/rudder-server/commit/6dff0cd24893972a82e84b0771295d52a39a625b))
* **batchrouter:** shutdown blocks on pending staging file notification to warehouse ([#7593](https://github.com/rudderlabs/rudder-server/issues/7593)) ([e3914d5](https://github.com/rudderlabs/rudder-server/commit/e3914d5e18e5e54107b69a11719c7402d4520826))
* failed records pages get slower with depth ([#7606](https://github.com/rudderlabs/rudder-server/issues/7606)) ([c6d8801](https://github.com/rudderlabs/rudder-server/commit/c6d880157808ca2e4e81a3e8f224f53be50f32a1))
* **jobsdb:** n_distinct test failing on postgres 17.12 ([#7604](https://github.com/rudderlabs/rudder-server/issues/7604)) ([a267b6c](https://github.com/rudderlabs/rudder-server/commit/a267b6c965f03fe61a8d35ec7bf9e8e3151f2e1d))
* **processor:** store snowpipe streaming batch jobs in job ID order per destination ([#7619](https://github.com/rudderlabs/rudder-server/issues/7619)) ([a607ec7](https://github.com/rudderlabs/rudder-server/commit/a607ec7be36d084dc435f3bdc06d1c9b88ea5159))
* rsources startup blocked by table locks when columns already exist ([#7605](https://github.com/rudderlabs/rudder-server/issues/7605)) ([28dd424](https://github.com/rudderlabs/rudder-server/commit/28dd42431efca674718250e87c864fd8db2b0c72))
* **warehouse:** scope retries triggers and pending counts ([#7569](https://github.com/rudderlabs/rudder-server/issues/7569)) ([4650408](https://github.com/rudderlabs/rudder-server/commit/46504088bef2f70bf0d650e8202c0f7c54f33f11))


### Miscellaneous

* **batchrouter:** extract reusable async destination steps ([#7594](https://github.com/rudderlabs/rudder-server/issues/7594)) ([5e9e003](https://github.com/rudderlabs/rudder-server/commit/5e9e00320a43937b59321b449027daf138ef8602))
* bump keydb client for discovery through the keydb Service ([#7535](https://github.com/rudderlabs/rudder-server/issues/7535)) ([09ba9be](https://github.com/rudderlabs/rudder-server/commit/09ba9be58dae521ed6c0374be10071793ba596b6))
* **ci:** pass src hydration test secret only to the package unit step ([#7600](https://github.com/rudderlabs/rudder-server/issues/7600)) ([32d3bbf](https://github.com/rudderlabs/rudder-server/commit/32d3bbf176457713eec0ffa2e7b8e3e52568aa16))
* **ci:** remove codecov ([#7598](https://github.com/rudderlabs/rudder-server/issues/7598)) ([2ab36a0](https://github.com/rudderlabs/rudder-server/commit/2ab36a02cfc4f2434788451428801c3812cc913e))
* sync release v1.93.0 to main branch ([#7590](https://github.com/rudderlabs/rudder-server/issues/7590)) ([a1310ff](https://github.com/rudderlabs/rudder-server/commit/a1310ff1c2d63a23e465736880d3c31253d9afa8))

## [1.93.1](https://github.com/rudderlabs/rudder-server/compare/v1.93.0...v1.93.1) (2026-11-18)


### Bug Fixes

* **processor:** store snowpipe streaming batch jobs in job ID order per destination ([#7619](https://github.com/rudderlabs/rudder-server/issues/7619)) ([3e4cf56](https://github.com/rudderlabs/rudder-server/commit/3e4cf56409863cb46aa052943caaf645677a822f))

## [1.93.0](https://github.com/rudderlabs/rudder-server/compare/v1.92.0...v1.93.0) (2026-11-09)


### Features

* **destination:** recognize machine_oauth accounts as oauth ([#7549](https://github.com/rudderlabs/rudder-server/issues/7549)) ([f51e4ca](https://github.com/rudderlabs/rudder-server/commit/f51e4cacacd9eccea44e0a7ae91b66968e3ab5de))
* incremental definitions on the v2 namespace config ([#7487](https://github.com/rudderlabs/rudder-server/issues/7487)) ([ce51e38](https://github.com/rudderlabs/rudder-server/commit/ce51e38e5dff3c085670cf50334725edc88d64a1))
* **processor:** add flag to abort python transformations on deployments that do not offer them ([#7571](https://github.com/rudderlabs/rudder-server/issues/7571)) ([ca85eb2](https://github.com/rudderlabs/rudder-server/commit/ca85eb2c0b02121c303146b2b99f5cbe4a036b07))
* **processor:** filter http v2 events by destination message types ([#7538](https://github.com/rudderlabs/rudder-server/issues/7538)) ([58fd176](https://github.com/rudderlabs/rudder-server/commit/58fd17637c1665c3811eb0eaacd5d9e20709b883))
* **processor:** send the workspace id to per-workspace pyt pods ([#7551](https://github.com/rudderlabs/rudder-server/issues/7551)) ([ea33835](https://github.com/rudderlabs/rudder-server/commit/ea33835bf0c1b42a6a35e560eb35af3561c5b3c2))
* **warehouse:** add maxcompute destination ([#7568](https://github.com/rudderlabs/rudder-server/issues/7568)) ([a64bfd9](https://github.com/rudderlabs/rudder-server/commit/a64bfd9f28145cbf4eb256d46d4ac16241618844))


### Bug Fixes

* **batchrouter:** abort bq stream all events jobs on terminal auth failures ([#7548](https://github.com/rudderlabs/rudder-server/issues/7548)) ([6b7e023](https://github.com/rudderlabs/rudder-server/commit/6b7e023b73748878358f29854b08a5e09b70f50d))
* bump andybalholm/brotli to v1.2.7 [SEC-759] ([#7525](https://github.com/rudderlabs/rudder-server/issues/7525)) ([6dfe468](https://github.com/rudderlabs/rudder-server/commit/6dfe46843808914fc39cd0e74b2309b74fac74b2))
* bump rudder-go-kit to v0.84.3 ([#7547](https://github.com/rudderlabs/rudder-server/issues/7547)) ([355054a](https://github.com/rudderlabs/rudder-server/commit/355054ac5bad20cdd7f8cd4b74129804947330fd))
* **core:** schema forwarder panics on shutdown ([#7519](https://github.com/rudderlabs/rudder-server/issues/7519)) ([dd61cfc](https://github.com/rudderlabs/rudder-server/commit/dd61cfc19a7f1f34ebb46f529a51ae7a84ba5ae6))
* database connections hang when context is cancelled during a copy ([#7578](https://github.com/rudderlabs/rudder-server/issues/7578)) ([8dae6e3](https://github.com/rudderlabs/rudder-server/commit/8dae6e3263faa6a6bd0752f836eeeb4177fd2767))
* **jobsdb:** compaction missing pairs after one that doesn't fit ([#7574](https://github.com/rudderlabs/rudder-server/issues/7574)) ([573271b](https://github.com/rudderlabs/rudder-server/commit/573271bd26621e858209b32c35c05aba107d1030))
* **jobsdb:** multiconsumer recovery misses a consumer's executing status after another consumer's later status ([#7554](https://github.com/rudderlabs/rudder-server/issues/7554)) ([69b43e0](https://github.com/rudderlabs/rudder-server/commit/69b43e0cf7031651b274553b4cc7f7b46f6d4333))
* **jobsdb:** old jobs not expiring for every consumer ([#7573](https://github.com/rudderlabs/rudder-server/issues/7573)) ([366f114](https://github.com/rudderlabs/rudder-server/commit/366f11440fde856d1090ff94326919d800f84b18))
* **jobsdb:** pickups stalling on status tables with skewed stats ([#7572](https://github.com/rudderlabs/rudder-server/issues/7572)) ([318446f](https://github.com/rudderlabs/rudder-server/commit/318446fc7911c656b4ea42a6d98bf380a8b6faaf))
* **jobsdb:** unionjobsdb functions pick the first datasets by table name ([#7558](https://github.com/rudderlabs/rudder-server/issues/7558)) ([e94d6c5](https://github.com/rudderlabs/rudder-server/commit/e94d6c568b84f44fa9665641c85cae4e94a6c099))
* **router:** event order test only counts drained jobs of the last dataset ([#7552](https://github.com/rudderlabs/rudder-server/issues/7552)) ([b0a097a](https://github.com/rudderlabs/rudder-server/commit/b0a097ae68dc0560b37c695765207dc727097b89))
* **router:** mask secrets in array-shaped reporting samples ([#7536](https://github.com/rudderlabs/rudder-server/issues/7536)) ([902160f](https://github.com/rudderlabs/rudder-server/commit/902160faaf09dd768a0447ba496edf5006541945))
* **warehouse:** hot-reload degraded workspaces without aborting restored uploads ([#7564](https://github.com/rudderlabs/rudder-server/issues/7564)) ([cb98598](https://github.com/rudderlabs/rudder-server/commit/cb9859881c81b77362bdb2157352e4d0ee7b273b))
* **warehouse:** match deltalake columns case-insensitively ([#7563](https://github.com/rudderlabs/rudder-server/issues/7563)) ([a7d30d7](https://github.com/rudderlabs/rudder-server/commit/a7d30d7617df280fbb984cdef6a6d34922329fc1))
* **warehouse:** migrate snowflake to gosnowflake v2.3.0 ([#7542](https://github.com/rudderlabs/rudder-server/issues/7542)) ([cc09426](https://github.com/rudderlabs/rudder-server/commit/cc094269b19bcb5077490c3bfa4d7500f6265222))
* **warehouse:** skip job-creation error log on router shutdown ([#7567](https://github.com/rudderlabs/rudder-server/issues/7567)) ([895367e](https://github.com/rudderlabs/rudder-server/commit/895367e52ba3dc3fd1d51a496db49410a9e03425))


### Miscellaneous

* **deps:** bump github.com/go-jose/go-jose/v4 from 4.1.4 to 4.1.6 ([#7545](https://github.com/rudderlabs/rudder-server/issues/7545)) ([35ee952](https://github.com/rudderlabs/rudder-server/commit/35ee9522de38b7ca5a4c3178189b9da4d27889a3))
* export only the +Inf bucket for limiter timers ([#7570](https://github.com/rudderlabs/rudder-server/issues/7570)) ([4429472](https://github.com/rudderlabs/rudder-server/commit/4429472a0d8b7b8ee44d48f80feb496cc256bb4f))
* **router:** add drainReason label to pipeline_processed_events ([#7561](https://github.com/rudderlabs/rudder-server/issues/7561)) ([af0aef8](https://github.com/rudderlabs/rudder-server/commit/af0aef8659376ace7f33a79503438db32c0361ab))
* sync release v1.92.0 to main branch ([#7534](https://github.com/rudderlabs/rudder-server/issues/7534)) ([9ab165d](https://github.com/rudderlabs/rudder-server/commit/9ab165dce8c95a0c051978d0afbcc9d943817163))
* **warehouse:** bump sqlconnect-go to v1.37.1 ([#7575](https://github.com/rudderlabs/rudder-server/issues/7575)) ([acdad67](https://github.com/rudderlabs/rudder-server/commit/acdad67a644dfdc3312d822d60178ff67ed31033))

## [1.92.1](https://github.com/rudderlabs/rudder-server/compare/v1.92.0...v1.92.1) (2026-10-28)


### Bug Fixes

* **warehouse:** migrate snowflake to gosnowflake v2.3.0 ([#7542](https://github.com/rudderlabs/rudder-server/issues/7542)) ([7d33b66](https://github.com/rudderlabs/rudder-server/commit/7d33b665655aef816d9a4c9a9bc60212afbaa53d))

## [1.92.0](https://github.com/rudderlabs/rudder-server/compare/v1.91.0...v1.92.0) (2026-10-26)


### Features

* **processor:** pyt test-pod deployer sets PYT_MODE=test ([#7506](https://github.com/rudderlabs/rudder-server/issues/7506)) ([a050ed6](https://github.com/rudderlabs/rudder-server/commit/a050ed6f2ff965108f5aaa2937b5d3575884033f))
* **processor:** reset the per-workspace pyt client on 421 ([#7494](https://github.com/rudderlabs/rudder-server/issues/7494)) ([83db4d6](https://github.com/rudderlabs/rudder-server/commit/83db4d69db3cb6bb1ce8d4e4cfc0ccd58ef39f81))
* **router:** re-fetch the cached OAuth token when the control plane holds a newer secret (PRO-5947) ([#7478](https://github.com/rudderlabs/rudder-server/issues/7478)) ([742779d](https://github.com/rudderlabs/rudder-server/commit/742779d042bb7004e5419dacfc8841d02c0bb419))
* **router:** tag oauth_action counters with destinationId and count AUTH_STATUS_INACTIVE (PRO-5946) ([#7477](https://github.com/rudderlabs/rudder-server/issues/7477)) ([0e15eb4](https://github.com/rudderlabs/rudder-server/commit/0e15eb49dfea1912f61d399866a0e4a28837b125))


### Bug Fixes

* flaky TestDrainConfigRoutine failing with "database is closed" ([#7489](https://github.com/rudderlabs/rudder-server/issues/7489)) ([9baa89f](https://github.com/rudderlabs/rudder-server/commit/9baa89f6783373eedf255c4ef90e108f87bf17b5))


### Miscellaneous

* block new ginkgo/gomega usage in tests ([#7502](https://github.com/rudderlabs/rudder-server/issues/7502)) ([e1c9d38](https://github.com/rudderlabs/rudder-server/commit/e1c9d38ea147b84a8737c2e7b5b7084342f9ef0d))
* bump dependency versions ([#7522](https://github.com/rudderlabs/rudder-server/issues/7522)) ([1067ff4](https://github.com/rudderlabs/rudder-server/commit/1067ff4ce12cfedc20fe15fb1a54f36f4c9ee442))
* enforce errors.AsType and point CLAUDE.md at AGENTS.md ([#7521](https://github.com/rudderlabs/rudder-server/issues/7521)) ([5c7e088](https://github.com/rudderlabs/rudder-server/commit/5c7e0886967072e7a484450eba72fe685f50d2d9))
* go 1.27.3 ([#7516](https://github.com/rudderlabs/rudder-server/issues/7516)) ([3c240a3](https://github.com/rudderlabs/rudder-server/commit/3c240a3e1222e4fa00aa2c7a277fa4a2e39480a2))
* migrate debugger, services, async destination and utils tests from ginkgo to testify ([#7503](https://github.com/rudderlabs/rudder-server/issues/7503)) ([1a8c85a](https://github.com/rudderlabs/rudder-server/commit/1a8c85add234533e98610ee9cb14cff8ca8e318d))
* migrate gateway, rsources, reporting, batchrouter and manager tests from ginkgo to testify ([#7507](https://github.com/rudderlabs/rudder-server/issues/7507)) ([ffdd505](https://github.com/rudderlabs/rudder-server/commit/ffdd50592c781f0fce8182622b97152217c7f64b))
* remove ginkgo and gomega from tests ([#7508](https://github.com/rudderlabs/rudder-server/issues/7508)) ([d3e7e0f](https://github.com/rudderlabs/rudder-server/commit/d3e7e0f3ed154a031c238c5af87f8e54c232d53b))

## [1.91.1](https://github.com/rudderlabs/rudder-server/compare/v1.91.0...v1.91.1) (2026-10-21)


### Miscellaneous

* go 1.27.3 ([#7516](https://github.com/rudderlabs/rudder-server/issues/7516)) ([e97067f](https://github.com/rudderlabs/rudder-server/commit/e97067f9003bf8eb73affdff40b211716f3f608f))

## [1.91.0](https://github.com/rudderlabs/rudder-server/compare/v1.90.0...v1.91.0) (2026-10-20)


### Features

* **jobsdb:** pending events gauge for the gw jobsdb ([#7447](https://github.com/rudderlabs/rudder-server/issues/7447)) ([fc539c4](https://github.com/rudderlabs/rudder-server/commit/fc539c46b69e79d49981aa8ec7ac3c05335e47f2))
* **processor:** report event_filter drops per reason and stop its succeeded rows ([#7454](https://github.com/rudderlabs/rudder-server/issues/7454)) ([5caff53](https://github.com/rudderlabs/rudder-server/commit/5caff53e9923c65edde3780dc4e552c3766efd89))


### Bug Fixes

* **destination:** authenticate marketo bulk uploads with bearer token ([#7510](https://github.com/rudderlabs/rudder-server/issues/7510)) ([3eaffad](https://github.com/rudderlabs/rudder-server/commit/3eaffadba1b87c274fd62031d87bdc954fa253a7))
* **processor:** exclude dropped jobs from tracked users and activation records ([#7485](https://github.com/rudderlabs/rudder-server/issues/7485)) ([526602c](https://github.com/rudderlabs/rudder-server/commit/526602c874d1e8adb98605d19397685a9821e266))
* **router:** enable live events payload masking by default ([#7500](https://github.com/rudderlabs/rudder-server/issues/7500)) ([8b5c22d](https://github.com/rudderlabs/rudder-server/commit/8b5c22d45339e88010af2d6f6c0c91803a87b999))
* **router:** mask multi-request delivery payloads ([#7476](https://github.com/rudderlabs/rudder-server/issues/7476)) ([f65572e](https://github.com/rudderlabs/rudder-server/commit/f65572e60651af6181e2741663b194cab681dabc))
* **router:** mask reporting sample event secrets ([#7497](https://github.com/rudderlabs/rudder-server/issues/7497)) ([833d694](https://github.com/rudderlabs/rudder-server/commit/833d6949ac725f42c3668bb12ec63945d87b5044))
* **router:** report destination status for v1 proxy deliveries in transformer_outgoing_request_count ([#7482](https://github.com/rudderlabs/rudder-server/issues/7482)) ([bba1c21](https://github.com/rudderlabs/rudder-server/commit/bba1c2169d44174d727794de1fd6d64e78f209fa))


### Miscellaneous

* bump sqlconnect-go to v1.34.0 ([#7479](https://github.com/rudderlabs/rudder-server/issues/7479)) ([71e8cfa](https://github.com/rudderlabs/rudder-server/commit/71e8cfaed951a296b1638e5a6fdea0f59958ac3f))
* stop setting in_reported_by on report rows ([#7458](https://github.com/rudderlabs/rudder-server/issues/7458)) ([814d149](https://github.com/rudderlabs/rudder-server/commit/814d149ff5e6ef1e13af52cd3d92174f7f0e14a7))
* sync release v1.90.0 to main branch ([#7475](https://github.com/rudderlabs/rudder-server/issues/7475)) ([d05fcbb](https://github.com/rudderlabs/rudder-server/commit/d05fcbb2a6df9dd215cf63cf46531ab973da2b09))
* **tooling:** move rudder-server test MinIO to Silo ([#7469](https://github.com/rudderlabs/rudder-server/issues/7469)) ([935bf59](https://github.com/rudderlabs/rudder-server/commit/935bf592f3caedb5c5b990f429fd0ffe25ccfefa))

## [1.90.1](https://github.com/rudderlabs/rudder-server/compare/v1.90.0...v1.90.1) (2026-10-14)


### Bug Fixes

* **router:** mask multi-request delivery payloads ([#7476](https://github.com/rudderlabs/rudder-server/issues/7476)) ([955580f](https://github.com/rudderlabs/rudder-server/commit/955580f720e440e0aee17035bce4cd1c942c9988))

## [1.90.0](https://github.com/rudderlabs/rudder-server/compare/v1.89.0...v1.90.0) (2026-10-12)


### Features

* **processor:** add source_out reporting metric ([#7435](https://github.com/rudderlabs/rudder-server/issues/7435)) ([909fba9](https://github.com/rudderlabs/rudder-server/commit/909fba94eee20feaa700b5c9b93d1f11ff555934))
* **processor:** allow disabling event schemas v2 per source ([#7429](https://github.com/rudderlabs/rudder-server/issues/7429)) ([a8c12b2](https://github.com/rudderlabs/rudder-server/commit/a8c12b2b04639e8cdc79034659ca47fbfd471263))
* **processor:** report dest_transformer diff rows for multiplexing destination transformations ([#7446](https://github.com/rudderlabs/rudder-server/issues/7446)) ([cd95c32](https://github.com/rudderlabs/rudder-server/commit/cd95c328e0d01c08cc259bdadaf6cd3062427a4c))
* **processor:** report dest_transformer succeeded for destinations without a destination transformation ([#7445](https://github.com/rudderlabs/rudder-server/issues/7445)) ([21f7e41](https://github.com/rudderlabs/rudder-server/commit/21f7e410b4f57fdabb522086c25c6b6d72575ddc))
* **processor:** report user_transformer succeeded for destinations without a user transformation ([#7440](https://github.com/rudderlabs/rudder-server/issues/7440)) ([f424257](https://github.com/rudderlabs/rudder-server/commit/f424257952fb5d599f0c4ae8aee5ca2dfb466ff7))
* **router:** mask live events destination credentials ([#7460](https://github.com/rudderlabs/rudder-server/issues/7460)) ([5fa5fe2](https://github.com/rudderlabs/rudder-server/commit/5fa5fe24f2e0ac4214111b75e4ec2b3f1c84a478))
* **warehouse:** add Microsoft Fabric destination ([#7441](https://github.com/rudderlabs/rudder-server/issues/7441)) ([74940c2](https://github.com/rudderlabs/rudder-server/commit/74940c24ae5e2f35ca939f2c18e17fb00c2c82fa))


### Bug Fixes

* **batchrouter:** do not abort warehouse jobs on a zero failure timestamp ([#7426](https://github.com/rudderlabs/rudder-server/issues/7426)) ([506f6d5](https://github.com/rudderlabs/rudder-server/commit/506f6d559e86b547d8ed27b6c63a31ae591f1f10))
* **batchrouter:** recover snowpipe streaming channels for tables dropped externally ([#7434](https://github.com/rudderlabs/rudder-server/issues/7434)) ([93cd81d](https://github.com/rudderlabs/rudder-server/commit/93cd81d96c891742d093bdb5e443743fc9329e9a))
* **destination:** encode Lytics bulk upload URL values ([#7433](https://github.com/rudderlabs/rudder-server/issues/7433)) ([08e6937](https://github.com/rudderlabs/rudder-server/commit/08e6937496dd7af2d91d8ffa88659d4875de08ba))
* **destination:** retry bqstream transport failures ([#7464](https://github.com/rudderlabs/rudder-server/issues/7464)) ([cd3dc3e](https://github.com/rudderlabs/rudder-server/commit/cd3dc3e74e8a37f6422809f318db7fde0768c771))
* **warehouse:** cap deltalake validation schema describes ([#7444](https://github.com/rudderlabs/rudder-server/issues/7444)) ([d119779](https://github.com/rudderlabs/rudder-server/commit/d119779487da0da2f731d48b81f43eb71065a1e5))
* **warehouse:** keep snowflake copy credentials out of logs ([#7442](https://github.com/rudderlabs/rudder-server/issues/7442)) ([f91747b](https://github.com/rudderlabs/rudder-server/commit/f91747b91312cfc463222fb076cdba9a70e72f83))
* **warehouse:** set explicit lineSep for deltalake csv copy ([#7455](https://github.com/rudderlabs/rudder-server/issues/7455)) ([cc22d18](https://github.com/rudderlabs/rudder-server/commit/cc22d18c43c2ad2d4f1ea23779ff2f662b12d854))


### Miscellaneous

* migrate self-hosted arm64 docker build runners to gha-runner-scale-set ([#7425](https://github.com/rudderlabs/rudder-server/issues/7425)) ([5cdffde](https://github.com/rudderlabs/rudder-server/commit/5cdffdea782c193803973e80e7e1bfeeb6841be6))
* **processor:** retire the destination-filter reorder, dedup and gw_ingested reporting flags ([#7450](https://github.com/rudderlabs/rudder-server/issues/7450)) ([1040511](https://github.com/rudderlabs/rudder-server/commit/1040511bef57ba60d6da3ca1b400685b2f1096f0))
* pull openapi-generator through the ECR pull-through cache ([#7449](https://github.com/rudderlabs/rudder-server/issues/7449)) ([6e9f920](https://github.com/rudderlabs/rudder-server/commit/6e9f92093d5aa121a3cf3c966dfe0250dea00d3a))

## [1.89.2](https://github.com/rudderlabs/rudder-server/compare/v1.89.1...v1.89.2) (2026-10-07)


### Bug Fixes

* **warehouse:** set explicit lineSep for deltalake csv copy ([#7455](https://github.com/rudderlabs/rudder-server/issues/7455)) ([1c7dfc2](https://github.com/rudderlabs/rudder-server/commit/1c7dfc22d1630436959c72c8d5260949ab9c7b0f))

## [1.89.1](https://github.com/rudderlabs/rudder-server/compare/v1.89.0...v1.89.1) (2026-09-29)


### Bug Fixes

* **batchrouter:** recover snowpipe streaming channels for tables dropped externally ([#7434](https://github.com/rudderlabs/rudder-server/issues/7434)) ([2c79aa8](https://github.com/rudderlabs/rudder-server/commit/2c79aa8657eec98f697d8158f0cc5028b9ef6491))

## [1.89.0](https://github.com/rudderlabs/rudder-server/compare/v1.88.0...v1.89.0) (2026-09-28)


### Features

* **warehouse:** add shared SQL identifier and string literal quoting helpers ([#7406](https://github.com/rudderlabs/rudder-server/issues/7406)) ([814f6db](https://github.com/rudderlabs/rudder-server/commit/814f6db72cee7b7a35aac78d73a66fe41f588bc5))


### Bug Fixes

* **warehouse:** quote azure synapse identifiers ([#7363](https://github.com/rudderlabs/rudder-server/issues/7363)) ([d399fd1](https://github.com/rudderlabs/rudder-server/commit/d399fd1ee1f5b0f75a39f321e81039bf481086dd))
* **warehouse:** quote bigquery identifiers ([#7366](https://github.com/rudderlabs/rudder-server/issues/7366)) ([89de526](https://github.com/rudderlabs/rudder-server/commit/89de52687f58885b4f37407773f7aac0045b4638))
* **warehouse:** quote clickhouse identifiers ([#7420](https://github.com/rudderlabs/rudder-server/issues/7420)) ([490c097](https://github.com/rudderlabs/rudder-server/commit/490c097c71c37916e3a52a16c1ce144760dd4459))
* **warehouse:** quote deltalake identifiers ([#7368](https://github.com/rudderlabs/rudder-server/issues/7368)) ([08f2f1e](https://github.com/rudderlabs/rudder-server/commit/08f2f1e7501af45f778affbe0c46b0507db1d295))
* **warehouse:** quote mssql identifiers ([#7364](https://github.com/rudderlabs/rudder-server/issues/7364)) ([695b881](https://github.com/rudderlabs/rudder-server/commit/695b881aa2f5c2ac47ac63225b2c4629d8e5fef8))
* **warehouse:** quote postgres load column list and bind schema existence check ([#7405](https://github.com/rudderlabs/rudder-server/issues/7405)) ([2ff81c1](https://github.com/rudderlabs/rudder-server/commit/2ff81c1af8c506745492b3da3055be0431b9968e))
* **warehouse:** quote redshift identifiers ([#7365](https://github.com/rudderlabs/rudder-server/issues/7365)) ([a3e2a3c](https://github.com/rudderlabs/rudder-server/commit/a3e2a3c06e99b6dac2f0d2df5542dc277358364f))
* **warehouse:** quote snowflake identifiers ([#7367](https://github.com/rudderlabs/rudder-server/issues/7367)) ([53d4891](https://github.com/rudderlabs/rudder-server/commit/53d489146181224b8ea66573b975775bb8651959))


### Miscellaneous

* sync release v1.88.0 to main branch ([#7415](https://github.com/rudderlabs/rudder-server/issues/7415)) ([130bdd3](https://github.com/rudderlabs/rudder-server/commit/130bdd357461681d8e330515ed45567c6569b7d8))
* **warehouse:** drop the per dialect identifier quoting wrappers ([#7421](https://github.com/rudderlabs/rudder-server/issues/7421)) ([ec0cf52](https://github.com/rudderlabs/rudder-server/commit/ec0cf524060d2fd77109b276f5dbfa9e559d7807))
* **warehouse:** drop the v2 suffix now v1 is gone ([#7418](https://github.com/rudderlabs/rudder-server/issues/7418)) ([b759c33](https://github.com/rudderlabs/rudder-server/commit/b759c3321b4fa41aae24ff2e677e948f781fbd4a))
* **warehouse:** move back to upstream clickhouse-go ([#7419](https://github.com/rudderlabs/rudder-server/issues/7419)) ([1a7e776](https://github.com/rudderlabs/rudder-server/commit/1a7e77640d44e5fb891a83a15a67d74594717a6f))
* **warehouse:** remove the ClickHouse v1 driver ([#7417](https://github.com/rudderlabs/rudder-server/issues/7417)) ([bd14179](https://github.com/rudderlabs/rudder-server/commit/bd14179a3c6cbf01182e7433c2446c6424acf094))
* **warehouse:** replace dead clickhouse blockSize with commitEvery ([#7427](https://github.com/rudderlabs/rudder-server/issues/7427)) ([0806478](https://github.com/rudderlabs/rudder-server/commit/0806478532f0f2fa38ad05a2c12957676e7ae35b))

## [1.88.0](https://github.com/rudderlabs/rudder-server/compare/v1.87.0...v1.88.0) (2026-09-21)


### Features

* **warehouse:** bigquery workload identity federation authentication ([#7361](https://github.com/rudderlabs/rudder-server/issues/7361)) ([d16ab5f](https://github.com/rudderlabs/rudder-server/commit/d16ab5f8a18ca81f2603b9450ef2322670535cf0))


### Bug Fixes

* bound clickHouse v2 s3 copy memory ([#7407](https://github.com/rudderlabs/rudder-server/issues/7407)) ([a17a78f](https://github.com/rudderlabs/rudder-server/commit/a17a78f8b046420b6eca8bbfb76b7d00d7db28f2))


### Miscellaneous

* cleanup python mirroring ([#7395](https://github.com/rudderlabs/rudder-server/issues/7395)) ([9f9bcde](https://github.com/rudderlabs/rudder-server/commit/9f9bcde9d16a0182372863f3b7a09483c0a0fbc4))
* default failed-keys error capture on ([#7404](https://github.com/rudderlabs/rudder-server/issues/7404)) ([db84987](https://github.com/rudderlabs/rudder-server/commit/db849871a57b9832aaea4fa2e4187e4f1c9b34d1))
* sync release v1.87.0 to main branch ([#7394](https://github.com/rudderlabs/rudder-server/issues/7394)) ([80353d1](https://github.com/rudderlabs/rudder-server/commit/80353d18b25c4b58c874833a8c2e6ec508f5c073))
* tag namespace config http client stats with version and mode ([#7401](https://github.com/rudderlabs/rudder-server/issues/7401)) ([d152ae5](https://github.com/rudderlabs/rudder-server/commit/d152ae5513b63c414ede4d34b3c729a7f1644df6))

## [1.87.1](https://github.com/rudderlabs/rudder-server/compare/v1.87.0...v1.87.1) (2026-09-18)


### Bug Fixes

* bound clickHouse v2 s3 copy memory ([#7407](https://github.com/rudderlabs/rudder-server/issues/7407)) ([ee78070](https://github.com/rudderlabs/rudder-server/commit/ee780704b5e419d92ce01987ada13b1565921bb6))

## [1.87.0](https://github.com/rudderlabs/rudder-server/compare/v1.86.0...v1.87.0) (2026-09-15)


### Features

* backend config shadow mode ([#7340](https://github.com/rudderlabs/rudder-server/issues/7340)) ([4898165](https://github.com/rudderlabs/rudder-server/commit/4898165da311e5f7c388ed9e6826376bf2fec6e9))
* bump rudder-go-kit and go modules to Go 1.27.1 ([#7345](https://github.com/rudderlabs/rudder-server/issues/7345)) ([8d95c68](https://github.com/rudderlabs/rudder-server/commit/8d95c68dd367de8d35860131d166beec12c7f95a))
* **router:** read transformerProxy from transformer features before env ([#7337](https://github.com/rudderlabs/rudder-server/issues/7337)) ([e8f0ea6](https://github.com/rudderlabs/rudder-server/commit/e8f0ea6dc4a5429a9e2f253666ef38b65a678b16))


### Bug Fixes

* **batchrouter:** retry failed async manager initialization ([#7374](https://github.com/rudderlabs/rudder-server/issues/7374)) ([974d383](https://github.com/rudderlabs/rudder-server/commit/974d3835b029332dd1c0b62c8608e094e0ed2634))
* **router:** redact credentials from destination URLs in failure responses ([#7372](https://github.com/rudderlabs/rudder-server/issues/7372)) ([14659bf](https://github.com/rudderlabs/rudder-server/commit/14659bfe744940288c8afdd7c85243486319d92e))
* **router:** request fails with unexpected use of stub RoundTripper error ([#7386](https://github.com/rudderlabs/rudder-server/issues/7386)) ([2ff491f](https://github.com/rudderlabs/rudder-server/commit/2ff491fec4d49e53a0d0ccc37dd76ccafa5f3f2c))
* singer-protocol sources filtered destination config for source type cloud instead of cloudSource ([#7389](https://github.com/rudderlabs/rudder-server/issues/7389)) ([f48c997](https://github.com/rudderlabs/rudder-server/commit/f48c9979ff0724c72de6ef3b366cfa6950a48ec1))
* **warehouse:** instrument the clickhouse v2 load path ([#7355](https://github.com/rudderlabs/rudder-server/issues/7355)) ([4d743db](https://github.com/rudderlabs/rudder-server/commit/4d743db0bdf40f127ffcf782e4b4648507a92048))
* **warehouse:** pass temporary credentials to the clickhouse v2 s3 copy engine ([#7353](https://github.com/rudderlabs/rudder-server/issues/7353)) ([4d743db](https://github.com/rudderlabs/rudder-server/commit/4d743db0bdf40f127ffcf782e4b4648507a92048))
* **warehouse:** retire idle clickhouse v2 connections ([#7352](https://github.com/rudderlabs/rudder-server/issues/7352)) ([4d743db](https://github.com/rudderlabs/rudder-server/commit/4d743db0bdf40f127ffcf782e4b4648507a92048))
* **warehouse:** retry a failed clickhouse v2 block ([#7354](https://github.com/rudderlabs/rudder-server/issues/7354)) ([4d743db](https://github.com/rudderlabs/rudder-server/commit/4d743db0bdf40f127ffcf782e4b4648507a92048))


### Miscellaneous

* log the candidate error when a backend config shadow sample fails to fetch ([#7383](https://github.com/rudderlabs/rudder-server/issues/7383)) ([eaa9b61](https://github.com/rudderlabs/rudder-server/commit/eaa9b6165551bdc50be7727abcad69964a87e32a))
* **processor:** assemble side-PU report metrics at end of preprocess stage ([#7346](https://github.com/rudderlabs/rudder-server/issues/7346)) ([4540876](https://github.com/rudderlabs/rudder-server/commit/4540876341235db608ebc18abc19c13d053fd12f))
* sync release v1.86.0 to main branch ([#7356](https://github.com/rudderlabs/rudder-server/issues/7356)) ([6868c6c](https://github.com/rudderlabs/rudder-server/commit/6868c6c2c3a9ee131f7b5c9849e354e142b7c797))

## [1.86.1](https://github.com/rudderlabs/rudder-server/compare/v1.86.0...v1.86.1) (2026-09-09)


### Bug Fixes

* **warehouse:** instrument the clickhouse v2 load path ([#7355](https://github.com/rudderlabs/rudder-server/issues/7355)) ([6456c64](https://github.com/rudderlabs/rudder-server/commit/6456c6417e4d24fb8e3b6fecac972cf21b045616))
* **warehouse:** pass temporary credentials to the clickhouse v2 s3 copy engine ([#7353](https://github.com/rudderlabs/rudder-server/issues/7353)) ([c835fc0](https://github.com/rudderlabs/rudder-server/commit/c835fc067489cb66c388c4807e7bc7c116abac3c))
* **warehouse:** retire idle clickhouse v2 connections ([#7352](https://github.com/rudderlabs/rudder-server/issues/7352)) ([3a1407c](https://github.com/rudderlabs/rudder-server/commit/3a1407ccfa7cd0c7ac939018de5782bc43dbcb6b))
* **warehouse:** retry a failed clickhouse v2 block ([#7354](https://github.com/rudderlabs/rudder-server/issues/7354)) ([72390f6](https://github.com/rudderlabs/rudder-server/commit/72390f6e169e48cc151e7ab385ac28bb7a2afcf5))

## [1.86.0](https://github.com/rudderlabs/rudder-server/compare/v1.85.0...v1.86.0) (2026-09-07)


### Features

* backend config v2-to-v1 mapper ([#7315](https://github.com/rudderlabs/rudder-server/issues/7315)) ([887f6d2](https://github.com/rudderlabs/rudder-server/commit/887f6d28d856e65e5e6d8faac1178b97382adac1))
* **core:** capture the final recorded error for failed rETL records ([#7295](https://github.com/rudderlabs/rudder-server/issues/7295)) ([f4dc4d9](https://github.com/rudderlabs/rudder-server/commit/f4dc4d91c10202215f36a91e5f642f843808baa9))
* per-destination visibility at the destination-filter boundary ([#7283](https://github.com/rudderlabs/rudder-server/issues/7283)) ([3d83f02](https://github.com/rudderlabs/rudder-server/commit/3d83f02a3453d7aa4ae56935334ace074e18893e))
* user_suppression counter via suppressed dummy jobs ([#7325](https://github.com/rudderlabs/rudder-server/issues/7325)) ([77d3d37](https://github.com/rudderlabs/rudder-server/commit/77d3d3769126713e949860d318d7c568a5784d1d))
* **warehouse:** support jsonPaths for gcs datalake ([#7333](https://github.com/rudderlabs/rudder-server/issues/7333)) ([e714140](https://github.com/rudderlabs/rudder-server/commit/e71414019924594a70d012ca3221fb2fd454cf07))


### Bug Fixes

* rsources failed-records pagination drops records across failed-key boundaries ([#7329](https://github.com/rudderlabs/rudder-server/issues/7329)) ([0a50439](https://github.com/rudderlabs/rudder-server/commit/0a504397fcd9db8692295291086655a2650ae1a2))
* **warehouse:** stop logging full schemas on table-level schema mismatch ([#7339](https://github.com/rudderlabs/rudder-server/issues/7339)) ([f244c14](https://github.com/rudderlabs/rudder-server/commit/f244c1457b14d8029b80bb73b59b79d74ef3f525))
* **warehouse:** upgrade clickhouse v2 driver ([#7332](https://github.com/rudderlabs/rudder-server/issues/7332)) ([e2c5cb9](https://github.com/rudderlabs/rudder-server/commit/e2c5cb961c28ac678ff9d2cbcb05f88fd17ab504))


### Miscellaneous

* **ci:** remove unused Snyk policy file (SEC-409) ([#7317](https://github.com/rudderlabs/rudder-server/issues/7317)) ([d60b3c6](https://github.com/rudderlabs/rudder-server/commit/d60b3c63e5956815cad1fcb2352a9b17f21bfb17))
* make reporting 413 handling unconditional ([#7313](https://github.com/rudderlabs/rudder-server/issues/7313)) ([d2474e9](https://github.com/rudderlabs/rudder-server/commit/d2474e9768749f153d8fbeafe6776a999c2bbd6b))
* moving pyt contract tests ([#7327](https://github.com/rudderlabs/rudder-server/issues/7327)) ([8316af2](https://github.com/rudderlabs/rudder-server/commit/8316af298a900bc8c1f992e43af466c4ecb55686))
* **processor:** pipeline attribution in processor stats ([#7326](https://github.com/rudderlabs/rudder-server/issues/7326)) ([3e97f7c](https://github.com/rudderlabs/rudder-server/commit/3e97f7c94231112de8deab437468ac87a8f88887))
* skip consent and connection-mode filtering for replays of non-existent connections ([#7323](https://github.com/rudderlabs/rudder-server/issues/7323)) ([d2474e9](https://github.com/rudderlabs/rudder-server/commit/d2474e9768749f153d8fbeafe6776a999c2bbd6b))

## [1.85.0](https://github.com/rudderlabs/rudder-server/compare/v1.84.0...v1.85.0) (2026-08-31)


### Features

* backend config v2 resolver with stub mapper ([#7275](https://github.com/rudderlabs/rudder-server/issues/7275)) ([267b973](https://github.com/rudderlabs/rudder-server/commit/267b9735dbd8f8ad84a40121ce6818063161e61e))
* **warehouse:** clickhouse v2 connection and schema ([#7301](https://github.com/rudderlabs/rudder-server/issues/7301)) ([2eb1fa6](https://github.com/rudderlabs/rudder-server/commit/2eb1fa69c64455dd7213fc06ff0f37d83a1e426b))
* **warehouse:** clickhouse v2 ddl operations ([#7302](https://github.com/rudderlabs/rudder-server/issues/7302)) ([f2887c5](https://github.com/rudderlabs/rudder-server/commit/f2887c56b62f143578e312c73f1e1afdb738d13f))
* **warehouse:** clickhouse v2 loading ([#7303](https://github.com/rudderlabs/rudder-server/issues/7303)) ([3e48618](https://github.com/rudderlabs/rudder-server/commit/3e48618d6bdc74af2893dd30124678b02795627f))
* **warehouse:** enable the clickhouse v2 driver behind a flag ([#7311](https://github.com/rudderlabs/rudder-server/issues/7311)) ([3ce1da5](https://github.com/rudderlabs/rudder-server/commit/3ce1da58c141b0513b3df2cab88d3d9c820317fb))


### Bug Fixes

* race conditions while counting initial pending events can cause wrong counting ([#7292](https://github.com/rudderlabs/rudder-server/issues/7292)) ([3efa718](https://github.com/rudderlabs/rudder-server/commit/3efa7182606b574ef45d9fd530ac2ff99fff2e51))
* replay destinations not using the config corresponding to their connected source type ([#7307](https://github.com/rudderlabs/rudder-server/issues/7307)) ([ee7aa93](https://github.com/rudderlabs/rudder-server/commit/ee7aa9386b40e0930cc0d66b7db1445c37ad8fdc))
* **router:** abort router-transform on proactive invalid_grant instead of retrying (INT-6779) ([#7175](https://github.com/rudderlabs/rudder-server/issues/7175)) ([4d7348d](https://github.com/rudderlabs/rudder-server/commit/4d7348d83aba19034c218cb3eda121698ec0262a))
* tracking plan merged config is cached without its event type ([#7314](https://github.com/rudderlabs/rudder-server/issues/7314)) ([624dd5c](https://github.com/rudderlabs/rudder-server/commit/624dd5c0f6eb9302260d1edc7713e203b94a49aa))


### Miscellaneous

* setattr/delattr hardening ([#7291](https://github.com/rudderlabs/rudder-server/issues/7291)) ([2855af4](https://github.com/rudderlabs/rudder-server/commit/2855af40303240b6c3cbe9310508eb1b9d67a7e6))
* sync release v1.84.0 to main branch ([#7306](https://github.com/rudderlabs/rudder-server/issues/7306)) ([fa102b7](https://github.com/rudderlabs/rudder-server/commit/fa102b798e81e2e5da889104fedd672545a3b99f))
* webhook reasons ([#7294](https://github.com/rudderlabs/rudder-server/issues/7294)) ([c298d59](https://github.com/rudderlabs/rudder-server/commit/c298d596af91b187c01aa356312e7f40d1bef1af))

## [1.84.0](https://github.com/rudderlabs/rudder-server/compare/v1.83.0...v1.84.0) (2026-08-24)


### Features

* add AGENTS.md for agent management and reference ([#7290](https://github.com/rudderlabs/rudder-server/issues/7290)) ([2d28b32](https://github.com/rudderlabs/rudder-server/commit/2d28b3265c92995a9a70da18d8d9046bd589eb57))
* **processor:** report duplicate events as dedup/filtered metrics ([#7280](https://github.com/rudderlabs/rudder-server/issues/7280)) ([f2655fb](https://github.com/rudderlabs/rudder-server/commit/f2655fbbe2260deb4e01c2a54da1a827291713bb))
* **warehouse:** add clickhouse driver interface ([#7296](https://github.com/rudderlabs/rudder-server/issues/7296)) ([239d9a4](https://github.com/rudderlabs/rudder-server/commit/239d9a4dd32cad05db39322118ec4638eace5ccc))


### Bug Fixes

* **processor:** proc destination hydration omitted destination's original id ([#7297](https://github.com/rudderlabs/rudder-server/issues/7297)) ([f389df4](https://github.com/rudderlabs/rudder-server/commit/f389df49bbac0af74898e0b6c41bedb769571480))
* **warehouse:** close load file descriptor in identity uploadFile ([#7186](https://github.com/rudderlabs/rudder-server/issues/7186)) ([bfd8bc9](https://github.com/rudderlabs/rudder-server/commit/bfd8bc9d20c3e3a7ec773a6f5ce6a98f2074bf41))


### Miscellaneous

* handle oversized reporting payloads ([#7293](https://github.com/rudderlabs/rudder-server/issues/7293)) ([7a83281](https://github.com/rudderlabs/rudder-server/commit/7a83281269e2d78fe41b05ca0ea37af17b1bda1e))
* pyt security hardening ([#7272](https://github.com/rudderlabs/rudder-server/issues/7272)) ([e13b731](https://github.com/rudderlabs/rudder-server/commit/e13b7315d420c35abb65e6687f62acea3725b858))

## [1.83.0](https://github.com/rudderlabs/rudder-server/compare/v1.82.0...v1.83.0) (2026-08-17)


### Features

* add OriginalID and OriginalDestinationID to support replay event transformations ([#7274](https://github.com/rudderlabs/rudder-server/issues/7274)) ([28d38e9](https://github.com/rudderlabs/rudder-server/commit/28d38e95d55e6d3b4a5e6e516316181c1dca151b))
* bingads integration tests ([#7253](https://github.com/rudderlabs/rudder-server/issues/7253)) ([fdb8c0a](https://github.com/rudderlabs/rudder-server/commit/fdb8c0a8e8534daa39cb6878d615c76734f48580))
* **processor:** fork event processing for rsources pipelines ([#7235](https://github.com/rudderlabs/rudder-server/issues/7235)) ([707ea06](https://github.com/rudderlabs/rudder-server/commit/707ea06afdba808b818e5e3e5ce8a46d0c9cf0c8))


### Bug Fixes

* pyt contract tests data race ([#7247](https://github.com/rudderlabs/rudder-server/issues/7247)) ([9e62d0c](https://github.com/rudderlabs/rudder-server/commit/9e62d0cf7de5c5e1551914114200968ce752b18b))


### Miscellaneous

* bump sqlconnect-go to v1.30.2 ([#7251](https://github.com/rudderlabs/rudder-server/issues/7251)) ([f5d6175](https://github.com/rudderlabs/rudder-server/commit/f5d61755700e27e4b465fc1e8a5d19392400f5c7))
* **jobsdb:** multi-consumer compaction improvements ([#7248](https://github.com/rudderlabs/rudder-server/issues/7248)) ([b4af86c](https://github.com/rudderlabs/rudder-server/commit/b4af86c680f833052a6952d5882efec2d2904d17))
* pyt contract tests for candidate releases ([#7252](https://github.com/rudderlabs/rudder-server/issues/7252)) ([149e91a](https://github.com/rudderlabs/rudder-server/commit/149e91aecaefe8067b107e9c6b772f0b0b3d9ec4))
* pyt contract tests for transformations auth ([#7239](https://github.com/rudderlabs/rudder-server/issues/7239)) ([ac4a859](https://github.com/rudderlabs/rudder-server/commit/ac4a85900346185723f71004e5a78c87e2722d41))
* **router:** support per-partition noOfWorkers override ([#7270](https://github.com/rudderlabs/rudder-server/issues/7270)) ([9d6f7cf](https://github.com/rudderlabs/rudder-server/commit/9d6f7cfbb26cbee122c47d0cb27998ebe10e5ebd))
* sync release v1.82.0 to main branch ([#7243](https://github.com/rudderlabs/rudder-server/issues/7243)) ([a6e29f2](https://github.com/rudderlabs/rudder-server/commit/a6e29f2af042425867b43746a50d6becca57b9bd))

## [1.82.0](https://github.com/rudderlabs/rudder-server/compare/v1.81.0...v1.82.0) (2026-08-03)


### Features

* **processor:** fork event processing for configured isolated destinations ([#7207](https://github.com/rudderlabs/rudder-server/issues/7207)) ([6eb91b4](https://github.com/rudderlabs/rudder-server/commit/6eb91b47bfa76631dd22e370f244e70a6547c07b))
* **processor:** isolated destination processing pipeline ([#7202](https://github.com/rudderlabs/rudder-server/issues/7202)) ([a684641](https://github.com/rudderlabs/rudder-server/commit/a684641a6705d0a377765b891868a162f2206b43))
* **router:** detect and classify transformer-proxy contract breaches (INT-6839) ([#7184](https://github.com/rudderlabs/rudder-server/issues/7184)) ([c7a15a8](https://github.com/rudderlabs/rudder-server/commit/c7a15a8d88fe248cacd19edadf0d4fc257cb290f))
* **router:** gate 296 delivered-with-warning behind per-workspace rollout ([#7217](https://github.com/rudderlabs/rudder-server/issues/7217)) ([1d772a1](https://github.com/rudderlabs/rudder-server/commit/1d772a1823ed23b073d44ac8cbd3b0949f443b36))


### Bug Fixes

* apply configured client QPS and Burst settings in restConfig ([#7220](https://github.com/rudderlabs/rudder-server/issues/7220)) ([762bc06](https://github.com/rudderlabs/rudder-server/commit/762bc06e2f45ae8660360c715539d2de0beade1b))
* gcs manager allows non-service account credentials and warehouse ssl keys can escape their containing path ([#7227](https://github.com/rudderlabs/rudder-server/issues/7227)) ([3e126b2](https://github.com/rudderlabs/rudder-server/commit/3e126b2027150b3aaae85500a658e3ef9b9d724c))
* mid-run pod deaths under concurrent test runs ([#7212](https://github.com/rudderlabs/rudder-server/issues/7212)) ([5279b64](https://github.com/rudderlabs/rudder-server/commit/5279b6473d1a6a6be6c87f349451f2c95b85f23a))
* normalize null BingAds offline conversion fields ([#7236](https://github.com/rudderlabs/rudder-server/issues/7236)) ([678f130](https://github.com/rudderlabs/rudder-server/commit/678f1307d47314bf148ba50c8edf849ab8c0e430))
* use correct JSON tag for adjustedConversionTime in bing-ads ([#7204](https://github.com/rudderlabs/rudder-server/issues/7204)) ([50df0f7](https://github.com/rudderlabs/rudder-server/commit/50df0f7a08c435e152a9d5bcdc4b25ba31344496))


### Miscellaneous

* add new readme logo ([#7200](https://github.com/rudderlabs/rudder-server/issues/7200)) ([ab86afd](https://github.com/rudderlabs/rudder-server/commit/ab86afdb1d2f27ed4a2f6ad545495655c8259e0c))
* **deps:** bump the go-deps group across 1 directory with 32 updates ([#7199](https://github.com/rudderlabs/rudder-server/issues/7199)) ([0eaa833](https://github.com/rudderlabs/rudder-server/commit/0eaa8337a3b2efa3d562b87af196730bc4456427))
* **jobsdb:** graceful shutdown of addNewDSLoop and refreshDSListLoop ([#7210](https://github.com/rudderlabs/rudder-server/issues/7210)) ([78e104c](https://github.com/rudderlabs/rudder-server/commit/78e104cb77d36bf4af7e6bf1b5e56b308f89081d))
* remove archiveInPreProcess processor toggle ([#7205](https://github.com/rudderlabs/rudder-server/issues/7205)) ([f471b1d](https://github.com/rudderlabs/rudder-server/commit/f471b1db7899e72770d99c79a89d270cf686ed7f))

## [1.81.5](https://github.com/rudderlabs/rudder-server/compare/v1.81.4...v1.81.5) (2026-07-31)


### Bug Fixes

* normalize null BingAds offline conversion fields ([#7236](https://github.com/rudderlabs/rudder-server/issues/7236)) ([bffc2b4](https://github.com/rudderlabs/rudder-server/commit/bffc2b49f85e1d1bd081779e4f7294a53d914a88))
## [1.81.4](https://github.com/rudderlabs/rudder-server/compare/v1.81.3...v1.81.4) (2026-07-28)


### Bug Fixes

* gcs manager allows non-service account credentials and warehouse ssl keys can escape their containing path ([#7227](https://github.com/rudderlabs/rudder-server/issues/7227)) ([9d1b171](https://github.com/rudderlabs/rudder-server/commit/9d1b171a1a5f522eff357cec2df003fe5ca9017b))

## [1.81.3](https://github.com/rudderlabs/rudder-server/compare/v1.81.2...v1.81.3) (2026-07-27)


### Bug Fixes

* apply configured client QPS and Burst settings in restConfig ([#7220](https://github.com/rudderlabs/rudder-server/issues/7220)) ([ab4dbf7](https://github.com/rudderlabs/rudder-server/commit/ab4dbf75140f7c7c515a59e86e7c75e2fc72fc76))

## [1.81.2](https://github.com/rudderlabs/rudder-server/compare/v1.81.1...v1.81.2) (2026-07-27)


### Bug Fixes

* mid-run pod deaths under concurrent test runs ([#7212](https://github.com/rudderlabs/rudder-server/issues/7212)) ([cf89256](https://github.com/rudderlabs/rudder-server/commit/cf89256c9dc4dc4f98e987d536b9d7078ea7720d))

## [1.81.1](https://github.com/rudderlabs/rudder-server/compare/v1.81.0...v1.81.1) (2026-07-22)


### Bug Fixes

* use correct JSON tag for adjustedConversionTime in bing-ads ([#7204](https://github.com/rudderlabs/rudder-server/issues/7204)) ([a95807f](https://github.com/rudderlabs/rudder-server/commit/a95807fe5b19100e30b63255bba78f66a633cc71))

## [1.81.0](https://github.com/rudderlabs/rudder-server/compare/v1.80.0...v1.81.0) (2026-07-20)


### Features

* run python transformation tests on ephemeral per-request pyt deployments  ([#7177](https://github.com/rudderlabs/rudder-server/issues/7177)) ([1008ae7](https://github.com/rudderlabs/rudder-server/commit/1008ae7405c39c410964d660aaac991bbc3e606d))
* support partition migration job fanout per jobsdb ([#7141](https://github.com/rudderlabs/rudder-server/issues/7141)) ([be42e48](https://github.com/rudderlabs/rudder-server/commit/be42e488e2cc4b65cdea7aa135c681890cbdde8d))


### Bug Fixes

* abort snowpipe events on channel bad request ([#7118](https://github.com/rudderlabs/rudder-server/issues/7118)) ([6c08584](https://github.com/rudderlabs/rudder-server/commit/6c08584a2eed6eacc76ae9e02d543228382f1a71))
* avoid redundant transformer statTags unmarshalling ([#7182](https://github.com/rudderlabs/rudder-server/issues/7182)) ([c3c283c](https://github.com/rudderlabs/rudder-server/commit/c3c283caad4700b6210b258680f06da58a1fa5d7))
* classify reverse-ETL sources from config for MAR metering ([#7159](https://github.com/rudderlabs/rudder-server/issues/7159)) ([fa7870f](https://github.com/rudderlabs/rudder-server/commit/fa7870f63bd6fcbfafa82a316050cdb19ab0e05b))
* detect server-side snowpipe channel failures via per-channel status at stuck threshold ([#7166](https://github.com/rudderlabs/rudder-server/issues/7166)) ([581410c](https://github.com/rudderlabs/rudder-server/commit/581410cb5c5e201705bd13064c61326b649d615d))
* kafkamanager compilation error ([#7189](https://github.com/rudderlabs/rudder-server/issues/7189)) ([1fb7f6e](https://github.com/rudderlabs/rudder-server/commit/1fb7f6e7f8743ae5cb0f62c6ab89355b0ff8f9b9))
* **kafka:** support insecure TLS skip verify config ([#7022](https://github.com/rudderlabs/rudder-server/issues/7022)) ([d01574f](https://github.com/rudderlabs/rudder-server/commit/d01574f99bab5de8bd1c2e129bed48606cfac703))
* preserve order when overflowing snowpipe insert batches ([#7178](https://github.com/rudderlabs/rudder-server/issues/7178)) ([9c01fa0](https://github.com/rudderlabs/rudder-server/commit/9c01fa0991eed768d77ea5b1a1001c11542f18da))
* quote postgres warehouse ddl identifiers ([#7127](https://github.com/rudderlabs/rudder-server/issues/7127)) ([5aeb481](https://github.com/rudderlabs/rudder-server/commit/5aeb4818bfbbe44a605ec12cdf634e081cdf3c35))
* **router:** emit invalid payload metric ([#7168](https://github.com/rudderlabs/rudder-server/issues/7168)) ([6e2009a](https://github.com/rudderlabs/rudder-server/commit/6e2009a9f942d71082f6419184a293126ae57c5a))
* update null to #N/A for salesforce bulk upload ([#7151](https://github.com/rudderlabs/rudder-server/issues/7151)) ([1dffd93](https://github.com/rudderlabs/rudder-server/commit/1dffd93e2e7b031a3f37fcae794c80a51a76eb73))
* **warehouse:** use pod identity for rudder-storage flow; keep S3-copy user fallback for user S3 destinations ([#7167](https://github.com/rudderlabs/rudder-server/issues/7167)) ([3f9aa32](https://github.com/rudderlabs/rudder-server/commit/3f9aa323a2e64cf294f2a696815a9a3b5864a5cd))


### Miscellaneous

* add contract tests for test endpoints in pytransformer ([#7147](https://github.com/rudderlabs/rudder-server/issues/7147)) ([3b210ec](https://github.com/rudderlabs/rudder-server/commit/3b210ec04969bcd94f6ed706bdc80a6507ca8cb8))
* bump compose-test to v0.1.5 to remediate pgx CVE-2026-33815 ([#7162](https://github.com/rudderlabs/rudder-server/issues/7162)) ([7672f96](https://github.com/rudderlabs/rudder-server/commit/7672f966144bd61cd49262e9bc6b05bfd03d3e10))
* **deps:** bump actions/checkout from 6.0.3 to 7.0.0 ([#7132](https://github.com/rudderlabs/rudder-server/issues/7132)) ([d453c93](https://github.com/rudderlabs/rudder-server/commit/d453c9312cabf97a83c1ec5cd75e105a4da20aad))
* **deps:** bump actions/setup-go from 6.4.0 to 6.5.0 ([#7150](https://github.com/rudderlabs/rudder-server/issues/7150)) ([75d9648](https://github.com/rudderlabs/rudder-server/commit/75d96486e1c217c1c227ee61c8bbe45a35dac7d3))
* **deps:** bump aws-actions/amazon-ecr-login from 2.1.5 to 2.1.6 ([#7109](https://github.com/rudderlabs/rudder-server/issues/7109)) ([7b2a859](https://github.com/rudderlabs/rudder-server/commit/7b2a85994856b2063a0c071154bebc352e882586))
* **deps:** bump aws-actions/configure-aws-credentials from 6.2.0 to 6.2.2 ([#7152](https://github.com/rudderlabs/rudder-server/issues/7152)) ([c984268](https://github.com/rudderlabs/rudder-server/commit/c9842682efb631d5f9c62e823912a48ec89f711e))
* **deps:** bump golangci/golangci-lint-action from 9.2.1 to 9.3.0 ([#7170](https://github.com/rudderlabs/rudder-server/issues/7170)) ([4565d25](https://github.com/rudderlabs/rudder-server/commit/4565d25715e7369c0c303cdf1085b0f0c206b8c7))
* **deps:** bump the frequent group across 1 directory with 4 updates ([#6891](https://github.com/rudderlabs/rudder-server/issues/6891)) ([88a0ddf](https://github.com/rudderlabs/rudder-server/commit/88a0ddf40fcfbe8b211c98f8747bbfee96fbc105))
* support compression in bqstream destinations ([#7142](https://github.com/rudderlabs/rudder-server/issues/7142)) ([0694f12](https://github.com/rudderlabs/rudder-server/commit/0694f127cce96380afff7c2f11072d53defa5003))

## [1.80.2](https://github.com/rudderlabs/rudder-server/compare/v1.80.1...v1.80.2) (2026-07-15)


### Bug Fixes

* preserve order when overflowing snowpipe insert batches ([#7178](https://github.com/rudderlabs/rudder-server/issues/7178)) ([ec8fd1f](https://github.com/rudderlabs/rudder-server/commit/ec8fd1fcab5c5a9efa5722c1c1687dc74e7200a5))

## [1.80.1](https://github.com/rudderlabs/rudder-server/compare/v1.80.0...v1.80.1) (2026-07-08)


### Bug Fixes

* classify reverse-ETL sources from config for MAR metering ([#7159](https://github.com/rudderlabs/rudder-server/issues/7159)) ([8e026e3](https://github.com/rudderlabs/rudder-server/commit/8e026e3a3441db07368d8074d0d58e7a7bab21af))

## [1.80.0](https://github.com/rudderlabs/rudder-server/compare/v1.79.0...v1.80.0) (2026-07-06)


### Features

* add control-plane connection management for processor ([#7126](https://github.com/rudderlabs/rudder-server/issues/7126)) ([ea6ca00](https://github.com/rudderlabs/rudder-server/commit/ea6ca006ddc9709978ea1391677e0bfd1f12c225))
* carry integration version on DestinationT to the transformer ([#7125](https://github.com/rudderlabs/rudder-server/issues/7125)) ([421c613](https://github.com/rudderlabs/rudder-server/commit/421c6132f2c6098d9d63c25c6f23c8c62325252e))
* implement Forward RPC for control-plane requests to workspace pyt transformers ([#7143](https://github.com/rudderlabs/rudder-server/issues/7143)) ([8a704cf](https://github.com/rudderlabs/rudder-server/commit/8a704cf6c5e038a6a66e3858916fbba815805933))
* implement Kubernetes deployment scaler for workspace replica management ([#7123](https://github.com/rudderlabs/rudder-server/issues/7123)) ([84fc747](https://github.com/rudderlabs/rudder-server/commit/84fc747b56f8d25b11cb3966db2650fd547f4dcd))
* monthly active records (MAR) metering pipeline ([#7119](https://github.com/rudderlabs/rudder-server/issues/7119)) ([d1df486](https://github.com/rudderlabs/rudder-server/commit/d1df4864058152bd669f025ff66b3ad16ce26582))


### Bug Fixes

* **router:** transformer returning response with empty metadata array causes server to panic ([#7144](https://github.com/rudderlabs/rudder-server/issues/7144)) ([d6a4dbc](https://github.com/rudderlabs/rudder-server/commit/d6a4dbc7b24b63c52ec41126525b08513b29a813))


### Miscellaneous

* enable compression for google pubsub ([#7137](https://github.com/rudderlabs/rudder-server/issues/7137)) ([11c9ab8](https://github.com/rudderlabs/rudder-server/commit/11c9ab8b50de16840031ef349f87090a0401eba3))

## [1.79.2](https://github.com/rudderlabs/rudder-server/compare/v1.79.1...v1.79.2) (2026-07-01)


### Bug Fixes

* **router:** transformer returning response with empty metadata array causes server to panic ([#7144](https://github.com/rudderlabs/rudder-server/issues/7144)) ([47573b3](https://github.com/rudderlabs/rudder-server/commit/47573b3c1e090b1ef949856d3a228ec8afdcfbcf))

## [1.79.1](https://github.com/rudderlabs/rudder-server/compare/v1.79.0...v1.79.1) (2026-06-30)


### Miscellaneous

* enable compression for google pubsub ([#7137](https://github.com/rudderlabs/rudder-server/issues/7137)) ([f48a5d3](https://github.com/rudderlabs/rudder-server/commit/f48a5d3d7f5312602a4acdaf2fd9e086638a6b41))

## [1.79.0](https://github.com/rudderlabs/rudder-server/compare/v1.78.0...v1.79.0) (2026-06-29)


### Features

* support compressing payloads in reporting client ([#7124](https://github.com/rudderlabs/rudder-server/issues/7124)) ([365b530](https://github.com/rudderlabs/rudder-server/commit/365b530b559f0e4549b9a16885a48873ad795d53))
* support deltalake azure hierarchical namespace folders ([#7089](https://github.com/rudderlabs/rudder-server/issues/7089)) ([61b41e4](https://github.com/rudderlabs/rudder-server/commit/61b41e42438a75fe71f18ac1217cc725ebb3ac81))


### Bug Fixes

* **jobsdb:** compaction panics with pq error column js.consumer does not exist at position ([#7133](https://github.com/rudderlabs/rudder-server/issues/7133)) ([f392a53](https://github.com/rudderlabs/rudder-server/commit/f392a5370bf06903bb0afcec122b319048c5bfad))
* panic in user transformer client due to timeout doesn't get recorded by alerts ([#7116](https://github.com/rudderlabs/rudder-server/issues/7116)) ([61b41e4](https://github.com/rudderlabs/rudder-server/commit/61b41e42438a75fe71f18ac1217cc725ebb3ac81))
* partition migration restarts server on slow in-progress wait ([#7129](https://github.com/rudderlabs/rudder-server/issues/7129)) ([d63d597](https://github.com/rudderlabs/rudder-server/commit/d63d59747077dfa17181a5bcdb2c22c893824c9c))


### Miscellaneous

* **jobsdb:** capturing multi-consumer pending events ([#7121](https://github.com/rudderlabs/rudder-server/issues/7121)) ([dc382f7](https://github.com/rudderlabs/rudder-server/commit/dc382f72b55efee948813850419da8cf14a15e5c))
* **jobsdb:** cleanup legacy configuration flags ([#7122](https://github.com/rudderlabs/rudder-server/issues/7122)) ([58778d5](https://github.com/rudderlabs/rudder-server/commit/58778d544bb91e0d87c04644648e6454d3e98332))
* **jobsdb:** multi-consumer compaction ([#7096](https://github.com/rudderlabs/rudder-server/issues/7096)) ([57f1ef5](https://github.com/rudderlabs/rudder-server/commit/57f1ef53329eceb55f62b26a08f40f0434695f35))
* **jobsdb:** multi-consumer get and noresults cache handling ([#7095](https://github.com/rudderlabs/rudder-server/issues/7095)) ([9d5c58a](https://github.com/rudderlabs/rudder-server/commit/9d5c58af6e8fd4302a99287a32f15df8e3b36842))
* **jobsdb:** multi-consumer get distinct consumers ([#7097](https://github.com/rudderlabs/rudder-server/issues/7097)) ([f68a56d](https://github.com/rudderlabs/rudder-server/commit/f68a56d77c3ad52bde28c400177784a1be9df10b))
* **jobsdb:** multi-consumer partition migration ([#7098](https://github.com/rudderlabs/rudder-server/issues/7098)) ([9cda68d](https://github.com/rudderlabs/rudder-server/commit/9cda68d47ab59d20e57b53c4168062d21d79d52c))
* **jobsdb:** multi-consumer-specific indexes and views ([#7093](https://github.com/rudderlabs/rudder-server/issues/7093)) ([61b41e4](https://github.com/rudderlabs/rudder-server/commit/61b41e42438a75fe71f18ac1217cc725ebb3ac81))
* **jobsdb:** multiconsumer flip, registry table and unionjobsdb ([#7094](https://github.com/rudderlabs/rudder-server/issues/7094)) ([9eff2e9](https://github.com/rudderlabs/rudder-server/commit/9eff2e90346a52e9eead5b8bafcec13adc79570a))
* **jobsdb:** new columns for multi-consumer jobsdb ([#7082](https://github.com/rudderlabs/rudder-server/issues/7082)) ([61b41e4](https://github.com/rudderlabs/rudder-server/commit/61b41e42438a75fe71f18ac1217cc725ebb3ac81))
* recreate stale rsources subscription on shared db ([#7108](https://github.com/rudderlabs/rudder-server/issues/7108)) ([c59e9e5](https://github.com/rudderlabs/rudder-server/commit/c59e9e55a673f200e413586d3dfefee39829712b))
* use priority pool at migration start while polling for pending jobs ([#7128](https://github.com/rudderlabs/rudder-server/issues/7128)) ([254ae15](https://github.com/rudderlabs/rudder-server/commit/254ae153e48943fed7e82ebda7d75388146b3965))

## [1.78.0](https://github.com/rudderlabs/rudder-server/compare/v1.77.0...v1.78.0) (2026-06-22)


### Features

* add and register bq stream v2 async destination manager ([#7057](https://github.com/rudderlabs/rudder-server/issues/7057)) ([787b7ac](https://github.com/rudderlabs/rudder-server/commit/787b7acb7f5bbca71688bb951d97f28c511f1ed9))
* add BQSTREAM_V2 destination type and bqstreamv2 building blocks ([#7056](https://github.com/rudderlabs/rudder-server/issues/7056)) ([02e84e5](https://github.com/rudderlabs/rudder-server/commit/02e84e59bfc1d2318a8513e126d7619ae3b1ce1f))
* **batchrouter:** raise getImportingJobs max iterations and remove payload size limit ([#7076](https://github.com/rudderlabs/rudder-server/issues/7076)) ([15707f6](https://github.com/rudderlabs/rudder-server/commit/15707f6e601c06b025cd192b730e723e30867895))
* **gateway:** throttling support for internal batch endpoint ([#7055](https://github.com/rudderlabs/rudder-server/issues/7055)) ([6b6ba65](https://github.com/rudderlabs/rudder-server/commit/6b6ba657da5e30e061a3c8cf6b38876fadf2a256))
* **jobsdb:** introduce compaction min ds age ([#7077](https://github.com/rudderlabs/rudder-server/issues/7077)) ([4d6d97a](https://github.com/rudderlabs/rudder-server/commit/4d6d97a7dec0e04c980ee1c8a51c623364b18659))
* **processor:** new intermediate jobsdb ([#7048](https://github.com/rudderlabs/rudder-server/issues/7048)) ([dfef1f1](https://github.com/rudderlabs/rudder-server/commit/dfef1f136879cd95250d3878b506aa4d82e99f52))


### Bug Fixes

* abort non-retryable Klaviyo upload errors instead of retrying ([#7085](https://github.com/rudderlabs/rudder-server/issues/7085)) ([4c3e4f1](https://github.com/rudderlabs/rudder-server/commit/4c3e4f1b57d0f1911129f7820e56f7ea9fe2b24b))
* **batchrouter:** correlate poll results by externalId instead of whole-row hash ([09326d2](https://github.com/rudderlabs/rudder-server/commit/09326d258568479ab5ba2c4fbeaea807ac934c14))
* **batchrouter:** report real status code and sample event for drained jobs ([#7104](https://github.com/rudderlabs/rudder-server/issues/7104)) ([d3fab82](https://github.com/rudderlabs/rudder-server/commit/d3fab820afabc285f091847197f836e804fbf1e5))
* internal endpoints enabled in open source version of rudder-server ([#7075](https://github.com/rudderlabs/rudder-server/issues/7075)) ([dc071cd](https://github.com/rudderlabs/rudder-server/commit/dc071cd0c2c911be63d98431e3ddf698238863de))
* **jobsdb:** get jobs lateral join against the v_last view ([#7105](https://github.com/rudderlabs/rudder-server/issues/7105)) ([853d14c](https://github.com/rudderlabs/rudder-server/commit/853d14c5196a3c757bdc68ca4ac8d03f101712df))
* klaviyo upload partial failures ([#7107](https://github.com/rudderlabs/rudder-server/issues/7107)) ([37e79e9](https://github.com/rudderlabs/rudder-server/commit/37e79e92b70773acb0edb8ba9739c415108ca981))
* **router:** shared barrier causing illegal job sequence errors ([#7101](https://github.com/rudderlabs/rudder-server/issues/7101)) ([b5435ba](https://github.com/rudderlabs/rudder-server/commit/b5435bac3c5efae39a4e2ed8739d0b1c52fa3e1f))


### Miscellaneous

* add BQSTREAM_V2 integration tests ([#7058](https://github.com/rudderlabs/rudder-server/issues/7058)) ([478e217](https://github.com/rudderlabs/rudder-server/commit/478e217f8c75ac6fe4ba5fa28a5478f2fb44ad5f))
* add rudderai announcement ([#7046](https://github.com/rudderlabs/rudder-server/issues/7046)) ([ff02fe8](https://github.com/rudderlabs/rudder-server/commit/ff02fe87d84a656b96ad9b5567d0aab2dcf67dee))
* bump codecov-action to 7.0.0 ([#7070](https://github.com/rudderlabs/rudder-server/issues/7070)) ([31f0623](https://github.com/rudderlabs/rudder-server/commit/31f06234305b963e53f1921cce438cba43e36093))
* cleanup embedded warehouse transformations ([#7072](https://github.com/rudderlabs/rudder-server/issues/7072)) ([31f0623](https://github.com/rudderlabs/rudder-server/commit/31f06234305b963e53f1921cce438cba43e36093))
* **deps:** bump actions/checkout from 6.0.2 to 6.0.3 ([#7084](https://github.com/rudderlabs/rudder-server/issues/7084)) ([745d5ab](https://github.com/rudderlabs/rudder-server/commit/745d5aba9c202f7f8e4d7299dc35cc26d1f2389a))
* **deps:** bump aws-actions/configure-aws-credentials from 6.1.2 to 6.2.0 ([#7081](https://github.com/rudderlabs/rudder-server/issues/7081)) ([19251cd](https://github.com/rudderlabs/rudder-server/commit/19251cd63c45fec87d5f3e0b481d9eb967f41cde))
* **jobsdb:** refactoring and cleanup ([#7043](https://github.com/rudderlabs/rudder-server/issues/7043)) ([2e4ea92](https://github.com/rudderlabs/rudder-server/commit/2e4ea9277e22664162b837c95f81f16d47a84c68))
* remove legacy warehouse endpoints ([#7090](https://github.com/rudderlabs/rudder-server/issues/7090)) ([6f85153](https://github.com/rudderlabs/rudder-server/commit/6f85153f2b4161c0dc8ee7eb1245aa512d35670a))
* rename bqstream all events ([#7088](https://github.com/rudderlabs/rudder-server/issues/7088)) ([4d9ad19](https://github.com/rudderlabs/rudder-server/commit/4d9ad19259465d1d097a0f2948c8975d0d08af22))
* **router:** rename experimental buffer size calculator to dynamic ([#7103](https://github.com/rudderlabs/rudder-server/issues/7103)) ([52896cd](https://github.com/rudderlabs/rudder-server/commit/52896cd5b6dae7751dcff3a5b205d528ad717d15))
* support using the full event schema key as pulsar ordering key ([#7086](https://github.com/rudderlabs/rudder-server/issues/7086)) ([ff50611](https://github.com/rudderlabs/rudder-server/commit/ff506112cde7c5e09ba5b36521102e0233ccbab6))

## [1.77.4](https://github.com/rudderlabs/rudder-server/compare/v1.77.3...v1.77.4) (2026-06-22)


### Bug Fixes

* klaviyo upload partial failures ([#7107](https://github.com/rudderlabs/rudder-server/issues/7107)) ([621a070](https://github.com/rudderlabs/rudder-server/commit/621a07018fde61be36fdd2d97f5dce05a8f26831))

## [1.77.3](https://github.com/rudderlabs/rudder-server/compare/v1.77.2...v1.77.3) (2026-06-17)


### Bug Fixes

* **batchrouter:** correlate poll results by externalId instead of whole-row hash ([ea126d3](https://github.com/rudderlabs/rudder-server/commit/ea126d39bb8a6263e92eb01ee0b795c71165c039))

## [1.77.2](https://github.com/rudderlabs/rudder-server/compare/v1.77.1...v1.77.2) (2026-06-16)


### Bug Fixes

* abort non-retryable Klaviyo upload errors instead of retrying ([#7085](https://github.com/rudderlabs/rudder-server/issues/7085)) ([a31d6e5](https://github.com/rudderlabs/rudder-server/commit/a31d6e581cfb4b64c50274e95d90a5155b2a125c))

## [1.77.1](https://github.com/rudderlabs/rudder-server/compare/v1.77.0...v1.77.1) (2026-06-10)


### Bug Fixes

* internal endpoints enabled in open source version of rudder-server ([#7075](https://github.com/rudderlabs/rudder-server/issues/7075)) ([b4f62a1](https://github.com/rudderlabs/rudder-server/commit/b4f62a149aeba975fd67775209360ebbb02bc8f4))

## [1.77.0](https://github.com/rudderlabs/rudder-server/compare/v1.76.0...v1.77.0) (2026-06-08)


### Features

* **jobsdb:** deferred status table lock during compaction ([#7020](https://github.com/rudderlabs/rudder-server/issues/7020)) ([d156057](https://github.com/rudderlabs/rudder-server/commit/d156057e5c1b66896c0616e7172074dd9cde5bfa))
* **jobsdb:** non-blocking dataset compaction ([#6967](https://github.com/rudderlabs/rudder-server/issues/6967)) ([e0838dc](https://github.com/rudderlabs/rudder-server/commit/e0838dcf70ce97290ba0c3320757650aca6fa514))
* **jobsdb:** versioned dataset list and non-blocking drop for completed datasets ([#6962](https://github.com/rudderlabs/rudder-server/issues/6962)) ([d7fe1ae](https://github.com/rudderlabs/rudder-server/commit/d7fe1ae941edc7a5299a6bb1a54744f78cd6bebb))


### Bug Fixes

* flaky cluster test ([#7003](https://github.com/rudderlabs/rudder-server/issues/7003)) ([d7fe1ae](https://github.com/rudderlabs/rudder-server/commit/d7fe1ae941edc7a5299a6bb1a54744f78cd6bebb))
* **jobsdb:** jobsdb_lock_total_time for dsMigrationLock missing ([#7066](https://github.com/rudderlabs/rudder-server/issues/7066)) ([7e00370](https://github.com/rudderlabs/rudder-server/commit/7e0037038c7bbd1cc7f079c3dd7f5124e40994bb))
* **jobsdb:** pq 42P01 error when trying to store to a dataset that has been dropped ([#7041](https://github.com/rudderlabs/rudder-server/issues/7041)) ([9db406d](https://github.com/rudderlabs/rudder-server/commit/9db406d286071cee3b366bdff512d5b848373db3))
* **jobsdb:** stale table count gauge after dropping dataset async ([#7063](https://github.com/rudderlabs/rudder-server/issues/7063)) ([4abb293](https://github.com/rudderlabs/rudder-server/commit/4abb293303dc4a44c78f91de9aade7241eb3bc14))
* server panics with sql database is closed in case of an etcd error ([#7023](https://github.com/rudderlabs/rudder-server/issues/7023)) ([15dc39a](https://github.com/rudderlabs/rudder-server/commit/15dc39a76a347967a888072ba5b45c3eaf468329))
* support scoped batchrouter datePrefixOverride ([#7037](https://github.com/rudderlabs/rudder-server/issues/7037)) ([9e8a0a8](https://github.com/rudderlabs/rudder-server/commit/9e8a0a87e58cef8e0479d012900255f5c0cc853a))


### Miscellaneous

* capture scheduler lag in stats ([#7017](https://github.com/rudderlabs/rudder-server/issues/7017)) ([0dcf2b4](https://github.com/rudderlabs/rudder-server/commit/0dcf2b45982779b39caa4b17789d5c6a8388fd28))
* **deps:** bump actions/create-github-app-token from 3.0.0 to 3.1.1 ([#6969](https://github.com/rudderlabs/rudder-server/issues/6969)) ([ee7f735](https://github.com/rudderlabs/rudder-server/commit/ee7f7355d8b347dae257d8eb44fdb929c6f6f64d))
* **deps:** bump actions/create-github-app-token from 3.1.1 to 3.2.0 ([#7013](https://github.com/rudderlabs/rudder-server/issues/7013)) ([ac5681b](https://github.com/rudderlabs/rudder-server/commit/ac5681b49f46d775d1a3c40b5934cce19de5eb95))
* **deps:** bump actions/labeler from 5.0.0 to 6.1.0 ([#6970](https://github.com/rudderlabs/rudder-server/issues/6970)) ([e748b86](https://github.com/rudderlabs/rudder-server/commit/e748b86168f0ef8f1fc71cc83e5821a4858c2d20))
* **deps:** bump actions/stale from 10.2.0 to 10.3.0 ([#7031](https://github.com/rudderlabs/rudder-server/issues/7031)) ([6cf6804](https://github.com/rudderlabs/rudder-server/commit/6cf6804bce9f1d986be775efba2b4481976761e0))
* **deps:** bump aws-actions/amazon-ecr-login from 2.1.4 to 2.1.5 ([#6972](https://github.com/rudderlabs/rudder-server/issues/6972)) ([e38a99d](https://github.com/rudderlabs/rudder-server/commit/e38a99d83f1d246765bdd550de18129f2d811f74))
* **deps:** bump aws-actions/configure-aws-credentials from 5.0.0 to 6.1.1 ([#6971](https://github.com/rudderlabs/rudder-server/issues/6971)) ([1114b7f](https://github.com/rudderlabs/rudder-server/commit/1114b7f2e40ff385cd4dcde9ffdb249dc283a895))
* **deps:** bump aws-actions/configure-aws-credentials from 6.1.1 to 6.1.2 ([#7049](https://github.com/rudderlabs/rudder-server/issues/7049)) ([e210e68](https://github.com/rudderlabs/rudder-server/commit/e210e6832da3246c05ba0b8028cfb656f923ff71))
* **deps:** bump codecov/codecov-action from 6.0.0 to 6.0.1 ([#7016](https://github.com/rudderlabs/rudder-server/issues/7016)) ([3d639f5](https://github.com/rudderlabs/rudder-server/commit/3d639f539d46a7a041fab17946a3acfc1cee5430))
* **deps:** bump docker/login-action from 4.1.0 to 4.2.0 ([#7035](https://github.com/rudderlabs/rudder-server/issues/7035)) ([b39183b](https://github.com/rudderlabs/rudder-server/commit/b39183b2fbf53c5c600b1d51d24705454aedb9ee))
* **deps:** bump docker/metadata-action from 6.0.0 to 6.1.0 ([#7032](https://github.com/rudderlabs/rudder-server/issues/7032)) ([574f7c8](https://github.com/rudderlabs/rudder-server/commit/574f7c8e7d12d8acd417113db77209baa4d06610))
* **deps:** bump docker/setup-buildx-action from 4.0.0 to 4.1.0 ([#7034](https://github.com/rudderlabs/rudder-server/issues/7034)) ([ff49009](https://github.com/rudderlabs/rudder-server/commit/ff49009499895262c14fd27c5cf9ba5be7a270a7))
* **deps:** bump golangci/golangci-lint-action from 8.0.0 to 9.2.1 ([#7044](https://github.com/rudderlabs/rudder-server/issues/7044)) ([56070dc](https://github.com/rudderlabs/rudder-server/commit/56070dc5e5364dbccf11b284bbe251cdf5de7f69))
* **deps:** bump slackapi/slack-github-action from 3.0.1 to 3.0.3 ([#6968](https://github.com/rudderlabs/rudder-server/issues/6968)) ([fd70e60](https://github.com/rudderlabs/rudder-server/commit/fd70e6047a3b0c5e1519fc6fee42955a1c368435))
* **deps:** bump step-security/harden-runner from 2.19.1 to 2.19.3 ([#7012](https://github.com/rudderlabs/rudder-server/issues/7012)) ([b4dc9b2](https://github.com/rudderlabs/rudder-server/commit/b4dc9b2d24b0c0df0e150921a251197f7cf71f31))
* **deps:** bump step-security/harden-runner from 2.19.3 to 2.19.4 ([#7033](https://github.com/rudderlabs/rudder-server/issues/7033)) ([ba82100](https://github.com/rudderlabs/rudder-server/commit/ba821008f151f5e00e2ba80f97e00291f2272fa2))
* **jobsdb:** avoid refreshing ds list from database in case of a stale ds error while updating job statuses ([#7024](https://github.com/rudderlabs/rudder-server/issues/7024)) ([de98ede](https://github.com/rudderlabs/rudder-server/commit/de98ede8cab8f70be592ab3a163635ea5a7ddd4a))
* **jobsdb:** lateral join for getting jobs ([#7007](https://github.com/rudderlabs/rudder-server/issues/7007)) ([7148a30](https://github.com/rudderlabs/rudder-server/commit/7148a30aa5b8234e3377d133c416a2b5b44154df))
* remove deprecated bulkStatusEnabled flag for snowpipe streaming ([#6992](https://github.com/rudderlabs/rudder-server/issues/6992)) ([d7fe1ae](https://github.com/rudderlabs/rudder-server/commit/d7fe1ae941edc7a5299a6bb1a54744f78cd6bebb))

## [1.76.1](https://github.com/rudderlabs/rudder-server/compare/v1.76.0...v1.76.1) (2026-06-02)


### Bug Fixes

* support scoped batchrouter datePrefixOverride ([#7037](https://github.com/rudderlabs/rudder-server/issues/7037)) ([83de6a9](https://github.com/rudderlabs/rudder-server/commit/83de6a9970a752e123c18ce21a90bfabd76f7497))

## [1.76.0](https://github.com/rudderlabs/rudder-server/compare/v1.75.0...v1.76.0) (2026-05-25)


### Features

* per-workspace PyT routing + cold-start handling ([#6978](https://github.com/rudderlabs/rudder-server/issues/6978)) ([d81e175](https://github.com/rudderlabs/rudder-server/commit/d81e175de3aaab93e19ce23f4b8181a0ecaedcaa))
* periodic cleanup of rsources shared db tables ([#6945](https://github.com/rudderlabs/rudder-server/issues/6945)) ([ed0dfe7](https://github.com/rudderlabs/rudder-server/commit/ed0dfe73fadd7906ee99f5f01f6df05d503763d8))


### Bug Fixes

* **batchrouter:** preserve prior LastJobStatus error on drain ([#6958](https://github.com/rudderlabs/rudder-server/issues/6958)) ([af31e62](https://github.com/rudderlabs/rudder-server/commit/af31e6272b1b9fb46bc4b99397412fd1a92b4bf0))
* **batchrouter:** preserve prior LastJobStatus error on drain ([#6958](https://github.com/rudderlabs/rudder-server/issues/6958)) ([193f797](https://github.com/rudderlabs/rudder-server/commit/193f797aed876d8e2ab33bcc62b91e333f617fc2))
* clickhouse quarter partition type ([#6965](https://github.com/rudderlabs/rudder-server/issues/6965)) ([af31e62](https://github.com/rudderlabs/rudder-server/commit/af31e6272b1b9fb46bc4b99397412fd1a92b4bf0))
* continuous backend config cache cause postgres disk bloat ([#6983](https://github.com/rudderlabs/rudder-server/issues/6983)) ([f45aa06](https://github.com/rudderlabs/rudder-server/commit/f45aa06febad1ba7098a5b37d6eadc9a6c4db3b9))
* ignore failed messages when source job run id exists ([#6981](https://github.com/rudderlabs/rudder-server/issues/6981)) ([045fdc0](https://github.com/rudderlabs/rudder-server/commit/045fdc038b08be5dd72358fec2a21c8f1da6c5b2))
* server getting stuck during startup while initializing rsources ([#6943](https://github.com/rudderlabs/rudder-server/issues/6943)) ([62791fa](https://github.com/rudderlabs/rudder-server/commit/62791fae73dce0f20ccf0037e811221f03d37e7e))
* snowpipe streaming bulk status offset ([#6966](https://github.com/rudderlabs/rudder-server/issues/6966)) ([af31e62](https://github.com/rudderlabs/rudder-server/commit/af31e6272b1b9fb46bc4b99397412fd1a92b4bf0))


### Miscellaneous

* **ci:** workflow cleanup (SEC-284) ([#6949](https://github.com/rudderlabs/rudder-server/issues/6949)) ([516ba5b](https://github.com/rudderlabs/rudder-server/commit/516ba5b05ae575570c76bda91adc19b7930d5387))
* **deps:** bump actions/upload-artifact from 7.0.0 to 7.0.1 ([#6892](https://github.com/rudderlabs/rudder-server/issues/6892)) ([866f04d](https://github.com/rudderlabs/rudder-server/commit/866f04d478ca2a36e62f6646dbdb7454aa34a85e))
* **deps:** bump aws-actions/amazon-ecr-login from 2.0.1 to 2.1.4 ([#6956](https://github.com/rudderlabs/rudder-server/issues/6956)) ([89f1168](https://github.com/rudderlabs/rudder-server/commit/89f1168a134e252e00e41ac372375c0e8115cd14))
* **deps:** bump docker/login-action from 4.0.0 to 4.1.0 ([#6881](https://github.com/rudderlabs/rudder-server/issues/6881)) ([5bca875](https://github.com/rudderlabs/rudder-server/commit/5bca8758283062b6362478f6ab02a17a0e4ebc8c))
* **deps:** bump rudderlabs/build-scan-push-action from 1.8.2 to 2.2.0 ([#6955](https://github.com/rudderlabs/rudder-server/issues/6955)) ([78cc895](https://github.com/rudderlabs/rudder-server/commit/78cc8956a750f4f20869451075c67ce48ec0daf5))
* **deps:** bump step-security/harden-runner from 2.16.0 to 2.19.1 ([#6957](https://github.com/rudderlabs/rudder-server/issues/6957)) ([cc5b578](https://github.com/rudderlabs/rudder-server/commit/cc5b578681e42f6f8c5be4a5b8dc65609aaa4e13))
* **jobsdb:** disable no results cache state filter optimization ([#6964](https://github.com/rudderlabs/rudder-server/issues/6964)) ([c20dad2](https://github.com/rudderlabs/rudder-server/commit/c20dad2998a6f084fbcb1461eadbb8b849e7e361))
* **jobsdb:** release dsList read lock early during store ([#6963](https://github.com/rudderlabs/rudder-server/issues/6963)) ([a172404](https://github.com/rudderlabs/rudder-server/commit/a17240415685b2ffc11bf0d425c325797c1f90e5))
* pyt contracts for ipc and multi threading ([#6942](https://github.com/rudderlabs/rudder-server/issues/6942)) ([d570865](https://github.com/rudderlabs/rudder-server/commit/d570865d77754b0c2b2c55c3798496e3ff4ee82f))
* remove unused sed deletion method from GZIPLocalFileHandler ([#6974](https://github.com/rudderlabs/rudder-server/issues/6974)) ([d788760](https://github.com/rudderlabs/rudder-server/commit/d78876071b51f249f8ebe0964e60bef4151ce4db))
* replace deprecated WithCredentialsJSON with WithAuthCredentialsJSON ([#6986](https://github.com/rudderlabs/rudder-server/issues/6986)) ([8395174](https://github.com/rudderlabs/rudder-server/commit/83951740e8bd8114b15d138d72899313525c611f))
* sync release v1.75.0 to main branch ([#6954](https://github.com/rudderlabs/rudder-server/issues/6954)) ([f16fe93](https://github.com/rudderlabs/rudder-server/commit/f16fe932ef44505ddd260b4202c09ae2b1582632))

## [1.75.3](https://github.com/rudderlabs/rudder-server/compare/v1.75.2...v1.75.3) (2026-05-20)


### Bug Fixes

* continuous backend config cache cause postgres disk bloat ([#6983](https://github.com/rudderlabs/rudder-server/issues/6983)) ([398f902](https://github.com/rudderlabs/rudder-server/commit/398f9028eb48c1a59fd515a686b38b573f1da6e7))

## [1.75.2](https://github.com/rudderlabs/rudder-server/compare/v1.75.1...v1.75.2) (2026-05-19)


### Bug Fixes

* clickhouse quarter partition type ([#6965](https://github.com/rudderlabs/rudder-server/issues/6965)) ([e4ebe9c](https://github.com/rudderlabs/rudder-server/commit/e4ebe9c49cc611bfeb076183d673675f1c101e21))
* snowpipe streaming bulk status offset ([#6966](https://github.com/rudderlabs/rudder-server/issues/6966)) ([1f2a141](https://github.com/rudderlabs/rudder-server/commit/1f2a141256db05dd53fddf6214d520d7325454fe))

## [1.75.1](https://github.com/rudderlabs/rudder-server/compare/v1.75.0...v1.75.1) (2026-05-15)


### Bug Fixes

* **batchrouter:** preserve prior LastJobStatus error on drain ([#6958](https://github.com/rudderlabs/rudder-server/issues/6958)) ([eaabb87](https://github.com/rudderlabs/rudder-server/commit/eaabb871d3ebc3c555af4d6de9083de173f6e549))

## [1.75.0](https://github.com/rudderlabs/rudder-server/compare/v1.74.0...v1.75.0) (2026-05-12)


### Features

* snowpipe batch status ([#6926](https://github.com/rudderlabs/rudder-server/issues/6926)) ([f00dd89](https://github.com/rudderlabs/rudder-server/commit/f00dd89f5463de3c6ce93e7dd3b97ac686c78d1d))
* support clickhouse day week month partitions ([#6931](https://github.com/rudderlabs/rudder-server/issues/6931)) ([00ff494](https://github.com/rudderlabs/rudder-server/commit/00ff494f39f66380c9c4dfbae0bb31cd52106331))
* support concurrency during partition migration flushing ([#6929](https://github.com/rudderlabs/rudder-server/issues/6929)) ([dd2f658](https://github.com/rudderlabs/rudder-server/commit/dd2f6585e0dc2922dafb8b031c01fe60bf977a16))


### Bug Fixes

* **router:** delays in finding worker slots when event ordering is disabled ([#6930](https://github.com/rudderlabs/rudder-server/issues/6930)) ([a7389f8](https://github.com/rudderlabs/rudder-server/commit/a7389f80de8eadfc2a0aad6bd47eb3c697be23d4))
* rsources failed keys batch fails to be inserted with postgres error 21000 ([#6940](https://github.com/rudderlabs/rudder-server/issues/6940)) ([3c7a1ec](https://github.com/rudderlabs/rudder-server/commit/3c7a1ec638ad94af59680d8e629333f0751918e1))
* salesforce bulk upload null and numeric CSV formatting ([#6923](https://github.com/rudderlabs/rudder-server/issues/6923)) ([5e67a45](https://github.com/rudderlabs/rudder-server/commit/5e67a458b15c53d8fe9ab47bbfb95f5b4a612287))


### Miscellaneous

* debug snowpipe streaming importing job size ([#6941](https://github.com/rudderlabs/rudder-server/issues/6941)) ([73d3bbe](https://github.com/rudderlabs/rudder-server/commit/73d3bbe4145e31fd13f23d94856424994b64c3ea))
* filtering overflow events for snowpipe streaming above 16MB ([#6921](https://github.com/rudderlabs/rudder-server/issues/6921)) ([2e5192b](https://github.com/rudderlabs/rudder-server/commit/2e5192b52fc70bf6f0b078939299206b80f7b91d))
* pyt managed session ([#6910](https://github.com/rudderlabs/rudder-server/issues/6910)) ([c7aa7c4](https://github.com/rudderlabs/rudder-server/commit/c7aa7c480c6080906dfeac067eb95d2df856b62a))
* remove deprecated fetch-tables endpoint ([#6944](https://github.com/rudderlabs/rudder-server/issues/6944)) ([fdb2649](https://github.com/rudderlabs/rudder-server/commit/fdb2649e8c4b787e2152fb6b2a59aed8e6589a54))
* sync release v1.74.0 to main branch ([#6920](https://github.com/rudderlabs/rudder-server/issues/6920)) ([e844f82](https://github.com/rudderlabs/rudder-server/commit/e844f82a937e050ea438e1c3bbb098060ba9a280))
* workflow cleanup ([#6924](https://github.com/rudderlabs/rudder-server/issues/6924)) ([da7161d](https://github.com/rudderlabs/rudder-server/commit/da7161d06a2c217a914b4c1eb299084b699121ff))

## [1.74.1](https://github.com/rudderlabs/rudder-server/compare/v1.74.0...v1.74.1) (2026-04-29)


### Bug Fixes

* salesforce bulk upload null and numeric CSV formatting ([#6923](https://github.com/rudderlabs/rudder-server/issues/6923)) ([dec04f3](https://github.com/rudderlabs/rudder-server/commit/dec04f33cfe759c06e0b28c0ba990c80e58a8f11))

## [1.74.0](https://github.com/rudderlabs/rudder-server/compare/v1.73.0...v1.74.0) (2026-04-27)


### Features

* add configurable batch size for bulk inserting failed rsources records ([#6873](https://github.com/rudderlabs/rudder-server/issues/6873)) ([d8f6ea0](https://github.com/rudderlabs/rudder-server/commit/d8f6ea011c0cadd1d36954b309ed09ec6aed0151))
* add native deletion support for identity removal in gzip files ([#6896](https://github.com/rudderlabs/rudder-server/issues/6896)) ([c1e27d0](https://github.com/rudderlabs/rudder-server/commit/c1e27d03c77d069800af77c8ec99d10c93c2823f))
* deep job pickups when no results cache is cold ([#6850](https://github.com/rudderlabs/rudder-server/issues/6850)) ([03e9d88](https://github.com/rudderlabs/rudder-server/commit/03e9d8859d19f235f66f2667f9ae9962fb78fd67))
* **jobsdb:** improve migration compaction ([#6844](https://github.com/rudderlabs/rudder-server/issues/6844)) ([b7f2b9f](https://github.com/rudderlabs/rudder-server/commit/b7f2b9f933ad832c586acb790f035171af66d775))


### Bug Fixes

* add correct host for salesforceBU destination ([#6906](https://github.com/rudderlabs/rudder-server/issues/6906)) ([2430cb4](https://github.com/rudderlabs/rudder-server/commit/2430cb4c15e1e514c922072d973280456e7e149d))
* batch router drained events metrics ([#6898](https://github.com/rudderlabs/rudder-server/issues/6898)) ([c5b2927](https://github.com/rudderlabs/rudder-server/commit/c5b29271dee4fac10433f79519eff6ea7b75003b))
* build action failing ([#6899](https://github.com/rudderlabs/rudder-server/issues/6899)) ([691a812](https://github.com/rudderlabs/rudder-server/commit/691a812c08c3bfc3cb7b593e6becdb72bd49a875))
* snowpipe struck scenarios ([#6895](https://github.com/rudderlabs/rudder-server/issues/6895)) ([35b07a8](https://github.com/rudderlabs/rudder-server/commit/35b07a8a0be760349f8db6b76525e37359df873b))
* use tid instead of vid ([#6908](https://github.com/rudderlabs/rudder-server/issues/6908)) ([954dcf7](https://github.com/rudderlabs/rudder-server/commit/954dcf72970e6649044503dcc3808e5ea802b6ba))


### Miscellaneous

* avoid marshalling proc error job payloads ([#6872](https://github.com/rudderlabs/rudder-server/issues/6872)) ([145826b](https://github.com/rudderlabs/rudder-server/commit/145826b19dba2c14241fc0f875a7c0f3afea4644))
* bump build-scan-push-action from v2.1.0 to v2.2.0 ([#6903](https://github.com/rudderlabs/rudder-server/issues/6903)) ([e917f9b](https://github.com/rudderlabs/rudder-server/commit/e917f9bf79ac24596ad01e568107980a063de015))
* contract tests for dns regressions and overrides ([#6864](https://github.com/rudderlabs/rudder-server/issues/6864)) ([b105678](https://github.com/rudderlabs/rudder-server/commit/b105678975636657a29e9abc959884340c750bef))
* pin and bump action refs (SEC-171) ([#6863](https://github.com/rudderlabs/rudder-server/issues/6863)) ([8089953](https://github.com/rudderlabs/rudder-server/commit/8089953c766566ff2acce7ae1a3b5129c75f542a))
* pytransformer pooling contract tests ([#6883](https://github.com/rudderlabs/rudder-server/issues/6883)) ([0530c8c](https://github.com/rudderlabs/rudder-server/commit/0530c8cc73c6f913a15c985024fb477517979023))
* scope workflow permissions to least privilege (SEC-167) ([#6911](https://github.com/rudderlabs/rudder-server/issues/6911)) ([5600dbe](https://github.com/rudderlabs/rudder-server/commit/5600dbe1055868f450b9182814fd859b681170db))
* update Slack notification method in scheduled release workflow ([#6879](https://github.com/rudderlabs/rudder-server/issues/6879)) ([3b67dcb](https://github.com/rudderlabs/rudder-server/commit/3b67dcb061984b614394226d60a220906c9a0e9e))
* **vuln:** zizmor --fix=all findings (SEC-199) ([#6905](https://github.com/rudderlabs/rudder-server/issues/6905)) ([d8cc34f](https://github.com/rudderlabs/rudder-server/commit/d8cc34fa4f166b5bd2c52483255c24a11a65ce74))

## [1.73.2](https://github.com/rudderlabs/rudder-server/compare/v1.73.1...v1.73.2) (2026-04-23)


### Bug Fixes

* add correct host for salesforceBU destination ([#6906](https://github.com/rudderlabs/rudder-server/issues/6906)) ([e73a82c](https://github.com/rudderlabs/rudder-server/commit/e73a82c72989cc12d0b17d9cd35fec380b85f746))

## [1.73.1](https://github.com/rudderlabs/rudder-server/compare/v1.73.0...v1.73.1) (2026-04-22)


### Bug Fixes

* batch router drained events metrics ([#6898](https://github.com/rudderlabs/rudder-server/issues/6898)) ([ae9f0c0](https://github.com/rudderlabs/rudder-server/commit/ae9f0c03458dfc16b614243d5a79751e75ded107))

## [1.73.0](https://github.com/rudderlabs/rudder-server/compare/v1.72.0...v1.73.0) (2026-04-13)


### Bug Fixes

* blacklist uts by transformation id ([#6832](https://github.com/rudderlabs/rudder-server/issues/6832)) ([a78fa93](https://github.com/rudderlabs/rudder-server/commit/a78fa93bd087eba73f3d612c6e3a7ba31b98c063))
* **warehouse:** intermittent failures in bigquery integration test partition listing ([#6862](https://github.com/rudderlabs/rudder-server/issues/6862)) ([f0bdc52](https://github.com/rudderlabs/rudder-server/commit/f0bdc529d99ec142fa9b3e14072c617dc63ea10f))
* **warehouse:** intermittent failures in bigquery integration test schema verification ([#6858](https://github.com/rudderlabs/rudder-server/issues/6858)) ([8244315](https://github.com/rudderlabs/rudder-server/commit/82443150b7d7d0c48c589045c1f98106ba4216f1))


### Miscellaneous

* add dependabot cooldown ([#6842](https://github.com/rudderlabs/rudder-server/issues/6842)) ([8a96763](https://github.com/rudderlabs/rudder-server/commit/8a967633088d3176df71c3aa73cd8f7bdcd151b7))
* apply security best practices from step security ([#6746](https://github.com/rudderlabs/rudder-server/issues/6746)) ([ec4390d](https://github.com/rudderlabs/rudder-server/commit/ec4390d496af53600d18b1430abb22bba7d7f283))
* change release to 1.73.0 ([370bbdb](https://github.com/rudderlabs/rudder-server/commit/370bbdb61dd5939f2d4bf20048bf5eafefb6ab54))
* **deps:** bump actions/checkout from 4.3.0 to 6.0.2 ([#6848](https://github.com/rudderlabs/rudder-server/issues/6848)) ([f393a5f](https://github.com/rudderlabs/rudder-server/commit/f393a5f91717090df7bed6e3314f8694a459116e))
* **deps:** bump actions/create-github-app-token from 2.1.4 to 3.0.0 ([#6845](https://github.com/rudderlabs/rudder-server/issues/6845)) ([7b5bd0f](https://github.com/rudderlabs/rudder-server/commit/7b5bd0fe63eab6c02d957a7796a15b5a2fbc63b1))
* **deps:** bump actions/download-artifact from 4.3.0 to 8.0.1 ([#6849](https://github.com/rudderlabs/rudder-server/issues/6849)) ([3d0c5f5](https://github.com/rudderlabs/rudder-server/commit/3d0c5f5708764a7daf6f4cbecaec83f16281fede))
* **deps:** bump actions/setup-go from 5.5.0 to 6.4.0 ([#6831](https://github.com/rudderlabs/rudder-server/issues/6831)) ([f4d7c78](https://github.com/rudderlabs/rudder-server/commit/f4d7c787704403633d433f4612a1d48e62fc91fe))
* **deps:** bump actions/stale from 9.1.0 to 10.2.0 ([#6805](https://github.com/rudderlabs/rudder-server/issues/6805)) ([fe697e3](https://github.com/rudderlabs/rudder-server/commit/fe697e3e01473c5fbc05115b3a135ea5e2412945))
* **deps:** bump actions/upload-artifact from 4.6.2 to 7.0.0 ([#6847](https://github.com/rudderlabs/rudder-server/issues/6847)) ([8cc34b8](https://github.com/rudderlabs/rudder-server/commit/8cc34b8f6d5af06a715f860eaeb2d238281d98b2))
* **deps:** bump codecov/codecov-action from 5.5.1 to 6.0.0 ([#6830](https://github.com/rudderlabs/rudder-server/issues/6830)) ([667d363](https://github.com/rudderlabs/rudder-server/commit/667d363d3764a1eae4a6a45bf77b6814f842ce3d))
* **deps:** bump docker/login-action from 3.4.0 to 4.0.0 ([#6808](https://github.com/rudderlabs/rudder-server/issues/6808)) ([fdd16b5](https://github.com/rudderlabs/rudder-server/commit/fdd16b51b8d8797f473788c72ef39a422128ad3d))
* **deps:** bump docker/metadata-action from 5.9.0 to 6.0.0 ([#6851](https://github.com/rudderlabs/rudder-server/issues/6851)) ([766203b](https://github.com/rudderlabs/rudder-server/commit/766203bcb697507ff18aaaff4b07babb8b408372))
* **deps:** bump docker/setup-buildx-action from 3.11.1 to 4.0.0 ([#6806](https://github.com/rudderlabs/rudder-server/issues/6806)) ([1ac9e51](https://github.com/rudderlabs/rudder-server/commit/1ac9e51d2c9740b758ca864e190f848152921e7f))
* **deps:** bump github.com/evanphx/json-patch from 0.5.2 to 5.9.11+incompatible ([#6853](https://github.com/rudderlabs/rudder-server/issues/6853)) ([8526e45](https://github.com/rudderlabs/rudder-server/commit/8526e45e729d20062928823c416a2db3651bd89f))
* **deps:** bump go dependencies ([#6816](https://github.com/rudderlabs/rudder-server/issues/6816)) ([5630ae4](https://github.com/rudderlabs/rudder-server/commit/5630ae456a1f89f7d64f31c0bb2e451533e8499c))
* **deps:** bump slackapi/slack-github-action from 1.26.0 to 3.0.1 ([#6846](https://github.com/rudderlabs/rudder-server/issues/6846)) ([b16d1f7](https://github.com/rudderlabs/rudder-server/commit/b16d1f7b083dd43ff59dff7c1d356fa01e97e6f9))
* **deps:** bump the go-deps group across 1 directory with 8 updates ([#6859](https://github.com/rudderlabs/rudder-server/issues/6859)) ([29c7c59](https://github.com/rudderlabs/rudder-server/commit/29c7c59c72e4e881aacdf13febef6296b96a2f9f))
* dispatch release events to operator/devops after image builds complete ([#6827](https://github.com/rudderlabs/rudder-server/issues/6827)) ([c9c0dde](https://github.com/rudderlabs/rudder-server/commit/c9c0dde9bc1142e041d8410cedbfccfca9d1dae1))
* remove rsources_failed_keys migration and unused code ([#6837](https://github.com/rudderlabs/rudder-server/issues/6837)) ([9460873](https://github.com/rudderlabs/rudder-server/commit/9460873a2606e1cbbc3064e7248661ad95002bae))
* **router:** kafka destination performance improvement ([#6836](https://github.com/rudderlabs/rudder-server/issues/6836)) ([90cbb45](https://github.com/rudderlabs/rudder-server/commit/90cbb45c5807e106c7d9be08119bd67685889247))
* sync release v1.72.0 to main branch ([#6829](https://github.com/rudderlabs/rudder-server/issues/6829)) ([cd13f36](https://github.com/rudderlabs/rudder-server/commit/cd13f36140bca778e24929c775220466dbdf1ebe))
* update openfaas-flask ecr repo ([#6828](https://github.com/rudderlabs/rudder-server/issues/6828)) ([3aa2485](https://github.com/rudderlabs/rudder-server/commit/3aa2485c4d27ab45022a674f105197c5d7f9095c))

## [1.72.1](https://github.com/rudderlabs/rudder-server/compare/v1.72.0...v1.72.1) (2026-03-31)


### Bug Fixes

* blacklist uts by transformation id ([#6832](https://github.com/rudderlabs/rudder-server/issues/6832)) ([a1d9613](https://github.com/rudderlabs/rudder-server/commit/a1d9613f17e4c334c232d4ff398743308cd52152))

## [1.72.0](https://github.com/rudderlabs/rudder-server/compare/v1.71.0...v1.72.0) (2026-03-30)


### Features

* **jobsdb:** migration optimizations for large number of datasets ([#6786](https://github.com/rudderlabs/rudder-server/issues/6786)) ([641f9fd](https://github.com/rudderlabs/rudder-server/commit/641f9fdcefda3b9dd567294cdd432e05b03ce257))


### Bug Fixes

* language label ([#6809](https://github.com/rudderlabs/rudder-server/issues/6809)) ([ac501c8](https://github.com/rudderlabs/rudder-server/commit/ac501c80162c853a5954e902fd85c33c7e7ea1d9))
* mirroring round trip comparison ([#6813](https://github.com/rudderlabs/rudder-server/issues/6813)) ([57a079b](https://github.com/rudderlabs/rudder-server/commit/57a079b23a5c81d3fb87cf8e49990cc4507318ce))
* sanity checks ([#6817](https://github.com/rudderlabs/rudder-server/issues/6817)) ([2969e3e](https://github.com/rudderlabs/rudder-server/commit/2969e3e49e91e778f673d9769be93951b19d0d56))


### Miscellaneous

* partition migration stress test and improvements ([#6802](https://github.com/rudderlabs/rudder-server/issues/6802)) ([419818a](https://github.com/rudderlabs/rudder-server/commit/419818a5c3e1b30000825e0ca36f06f2e41075a8))
* sync release v1.71.0 to main branch ([#6801](https://github.com/rudderlabs/rudder-server/issues/6801)) ([6a6ee90](https://github.com/rudderlabs/rudder-server/commit/6a6ee90e9c6641df7e70dfc60f0f256fa1e22f02))

## [1.71.2](https://github.com/rudderlabs/rudder-server/compare/v1.71.1...v1.71.2) (2026-03-26)


### Bug Fixes

* mirroring round trip comparison ([#6813](https://github.com/rudderlabs/rudder-server/issues/6813)) ([ffc11e2](https://github.com/rudderlabs/rudder-server/commit/ffc11e2d61064afe3a042aad32e7845e2c21c2f4))

## [1.71.1](https://github.com/rudderlabs/rudder-server/compare/v1.71.0...v1.71.1) (2026-03-25)


### Bug Fixes

* language label ([#6809](https://github.com/rudderlabs/rudder-server/issues/6809)) ([e12d57c](https://github.com/rudderlabs/rudder-server/commit/e12d57c2c08490beef336d96a6deebba30517e62))

## [1.71.1](https://github.com/rudderlabs/rudder-server/compare/v1.71.0...v1.71.1) (2026-03-25)


### Bug Fixes

* language label ([#6809](https://github.com/rudderlabs/rudder-server/issues/6809)) ([e12d57c](https://github.com/rudderlabs/rudder-server/commit/e12d57c2c08490beef336d96a6deebba30517e62))

## [1.71.0](https://github.com/rudderlabs/rudder-server/compare/v1.70.0...v1.71.0) (2026-03-23)


### Bug Fixes

* router panics when invalid header format is returned by transformer ([#6795](https://github.com/rudderlabs/rudder-server/issues/6795)) ([910f421](https://github.com/rudderlabs/rudder-server/commit/910f421b777e38daf500a35ac51539dda3342f4e))
* snowpipe streaming remove authz error handling ([#6777](https://github.com/rudderlabs/rudder-server/issues/6777)) ([910f421](https://github.com/rudderlabs/rudder-server/commit/910f421b777e38daf500a35ac51539dda3342f4e))
* snowpipe streaming remove authz error handling ([#6777](https://github.com/rudderlabs/rudder-server/issues/6777)) ([5eaffb6](https://github.com/rudderlabs/rudder-server/commit/5eaffb6daa6d857a8404a4a963634e727a938343))


### Miscellaneous

* bump rudder-schemas to 0.11.0 ([#6779](https://github.com/rudderlabs/rudder-server/issues/6779)) ([7c7296b](https://github.com/rudderlabs/rudder-server/commit/7c7296b6e1a5b67800c30af6cce5ef951fbf96ac))
* bump rudder-transformer to v1.126.2 ([#6774](https://github.com/rudderlabs/rudder-server/issues/6774)) ([69692ac](https://github.com/rudderlabs/rudder-server/commit/69692ac730d6c8a823afc89654e451c15e05d8f7))
* force release 1.71.0 ([#6791](https://github.com/rudderlabs/rudder-server/issues/6791)) ([9cf21c7](https://github.com/rudderlabs/rudder-server/commit/9cf21c7effc7ab8cf87fae412b58cf8072816424))
* **jobsdb:** partition migration improvements ([#6772](https://github.com/rudderlabs/rudder-server/issues/6772)) ([57b1c70](https://github.com/rudderlabs/rudder-server/commit/57b1c70a1b26aca730a2141aacaedefb0739e06d))
* sync release v1.70.0 to main branch ([#6775](https://github.com/rudderlabs/rudder-server/issues/6775)) ([74125a6](https://github.com/rudderlabs/rudder-server/commit/74125a6bb068673472f188814a1f742e60a8c0b3))
* ut mirror filtering ([#6776](https://github.com/rudderlabs/rudder-server/issues/6776)) ([fa4d1c4](https://github.com/rudderlabs/rudder-server/commit/fa4d1c4cb90480166efffa2ec2d976703d32db98))

## [1.70.2](https://github.com/rudderlabs/rudder-server/compare/v1.70.1...v1.70.2) (2026-03-23)


### Bug Fixes

* router panics when invalid header format is returned by transformer ([#6795](https://github.com/rudderlabs/rudder-server/issues/6795)) ([6023648](https://github.com/rudderlabs/rudder-server/commit/60236484c0789d24950e3ff5b5a2a75eafc80160))

## [1.70.1](https://github.com/rudderlabs/rudder-server/compare/v1.70.0...v1.70.1) (2026-03-19)


### Bug Fixes

* snowpipe streaming remove authz error handling ([#6777](https://github.com/rudderlabs/rudder-server/issues/6777)) ([3ecd5cd](https://github.com/rudderlabs/rudder-server/commit/3ecd5cdacf8b4fcfde7c4485bfe6dbf557254c94))

## [1.70.0](https://github.com/rudderlabs/rudder-server/compare/v1.69.0...v1.70.0) (2026-03-16)


### Features

* add a scheduled release cut workflow to cut release branches ([#6739](https://github.com/rudderlabs/rudder-server/issues/6739)) ([ab887ac](https://github.com/rudderlabs/rudder-server/commit/ab887ac57afcb61a520214342803a494d473bc3f))
* infer OAuth type from account definition when destination supports accounts ([#6718](https://github.com/rudderlabs/rudder-server/issues/6718)) ([00d1755](https://github.com/rudderlabs/rudder-server/commit/00d175524ea0804e0b0a125cd60979d90c7af1d5))


### Bug Fixes

* false sanity check failure due to empty response ([#6762](https://github.com/rudderlabs/rudder-server/issues/6762)) ([0384603](https://github.com/rudderlabs/rudder-server/commit/0384603fe4dd5e4176c98287b38b6c2c3ccddba1))
* gateway request blocked in store jobs blocking all other requests ([#6760](https://github.com/rudderlabs/rudder-server/issues/6760)) ([ca4d514](https://github.com/rudderlabs/rudder-server/commit/ca4d5144387437eb3c67009b365e40f7c1cd8bf5))
* respect context cancellation in gateway rate limiter ([#6751](https://github.com/rudderlabs/rudder-server/issues/6751)) ([589251a](https://github.com/rudderlabs/rudder-server/commit/589251a2348eb42108208492044052f13b8cc1a1))
* update prerelease branch versioning format in scheduled release workflow ([#6745](https://github.com/rudderlabs/rudder-server/issues/6745)) ([fede9e4](https://github.com/rudderlabs/rudder-server/commit/fede9e4623ceb3c5de0dfe29004d7b6c4470a099))


### Miscellaneous

* add check for pseudo-version dependencies in rudderlabs modules ([#6737](https://github.com/rudderlabs/rudder-server/issues/6737)) ([55ecd10](https://github.com/rudderlabs/rudder-server/commit/55ecd10e4ad32da658dfb7a663338f21f38af546))
* bump rudder-go-kit to 0.73.0 ([#6753](https://github.com/rudderlabs/rudder-server/issues/6753)) ([1743f6b](https://github.com/rudderlabs/rudder-server/commit/1743f6bc68e2b16d742cd47ebd64ce607378935d))
* remove gunicorn and add darwin compatibility ([#6742](https://github.com/rudderlabs/rudder-server/issues/6742)) ([392d1f4](https://github.com/rudderlabs/rudder-server/commit/392d1f418b5cb565b39a245983afffb93b2bc05b))
* use latest retryablehttp client ([#6754](https://github.com/rudderlabs/rudder-server/issues/6754)) ([629f036](https://github.com/rudderlabs/rudder-server/commit/629f03642231dbf601a84ebbd9e40f1a5df7f117))
* user rudo docker image for partition migration integration tests ([#6757](https://github.com/rudderlabs/rudder-server/issues/6757)) ([5022fbd](https://github.com/rudderlabs/rudder-server/commit/5022fbdcbce004b06fe40056fc98d73bb071091f))

## [1.69.0](https://github.com/rudderlabs/rudder-server/compare/v1.68.0...v1.69.0) (2026-03-03)


### Bug Fixes

* application context for async jobs framework ([#6709](https://github.com/rudderlabs/rudder-server/issues/6709)) ([8dd73ad](https://github.com/rudderlabs/rudder-server/commit/8dd73adeff30dcd61de3603496ee119f59cfd8fe))
* **batchrouter:** klaviyo bulk upload manager tries to update zero-valued job ids in case of failures causing panics ([#6701](https://github.com/rudderlabs/rudder-server/issues/6701)) ([67befa5](https://github.com/rudderlabs/rudder-server/commit/67befa5e93ba9c7a05d4099b0b74f2588c65bd4d))
* false sanity check failures ([#6713](https://github.com/rudderlabs/rudder-server/issues/6713)) ([ec12382](https://github.com/rudderlabs/rudder-server/commit/ec12382ee6382bcc871d97aff5470a86c9ceff3e))
* snowpipe streaming delete channel logs ([#6695](https://github.com/rudderlabs/rudder-server/issues/6695)) ([8998ece](https://github.com/rudderlabs/rudder-server/commit/8998ece901979eabc85a6fa8c60db9ac0cb79c62))
* snowpipe streaming poll re-create channel in case of invalid ([#6711](https://github.com/rudderlabs/rudder-server/issues/6711)) ([e379c1f](https://github.com/rudderlabs/rudder-server/commit/e379c1f7e735f6db9bf5582d5706944c9efb46d5))
* snowpipe streaming recreate channel error response ([#6717](https://github.com/rudderlabs/rudder-server/issues/6717)) ([bceafef](https://github.com/rudderlabs/rudder-server/commit/bceafef199938e849ffb28fb789410f89423642a))


### Miscellaneous

* add backwards compatibility tests for getCredential ([#6719](https://github.com/rudderlabs/rudder-server/issues/6719)) ([32dbe77](https://github.com/rudderlabs/rudder-server/commit/32dbe7709bb6c1e3b9645bb15f5308c2f3cc8b4c))
* add geolocation backwards compatibility test ([#6720](https://github.com/rudderlabs/rudder-server/issues/6720)) ([c03af7d](https://github.com/rudderlabs/rudder-server/commit/c03af7d373bdd15bf992d1dad097376e4ad6a66a))
* add more test cases for pytransformer contract backwards compatibility ([#6698](https://github.com/rudderlabs/rudder-server/issues/6698)) ([9b59ab3](https://github.com/rudderlabs/rudder-server/commit/9b59ab3be274219d30fb291410e8b5a1c44a9cc3))
* additional logs for async framework ([#6708](https://github.com/rudderlabs/rudder-server/issues/6708)) ([c16c885](https://github.com/rudderlabs/rudder-server/commit/c16c88523e2cac8e0ab502de04eda00e2fb1b938))
* force release 1.69.0 ([#6730](https://github.com/rudderlabs/rudder-server/issues/6730)) ([2390bfb](https://github.com/rudderlabs/rudder-server/commit/2390bfbc87dab8f6a017e4097ad527e79645d676))
* **gateway:** acknowledge reload requests in a transaction ([#6706](https://github.com/rudderlabs/rudder-server/issues/6706)) ([ef467b1](https://github.com/rudderlabs/rudder-server/commit/ef467b13eef753fc7764de646cb0fac56aacb754))
* **jobsdb:** optimize partition id read exclusion filter ([#6724](https://github.com/rudderlabs/rudder-server/issues/6724)) ([936b9aa](https://github.com/rudderlabs/rudder-server/commit/936b9aaed96421df00a5b7c6cc041e1fd3de6ce7))
* move oauth destination logic to backend-config package ([#6677](https://github.com/rudderlabs/rudder-server/issues/6677)) ([4d194a3](https://github.com/rudderlabs/rudder-server/commit/4d194a3e07dcb3e7c431e5a2d911eed9c5cf53c7))
* pytransformer contract testing ([#6672](https://github.com/rudderlabs/rudder-server/issues/6672)) ([395a4fb](https://github.com/rudderlabs/rudder-server/commit/395a4fbf0431d7a06256a0e66b9e1266f192e404))
* replace goimports with gci ([#6722](https://github.com/rudderlabs/rudder-server/issues/6722)) ([5947894](https://github.com/rudderlabs/rudder-server/commit/59478940928509b5d97b1362e83743c8fa65dfd7))
* snowpipe streaming duplicate events due to offset ([#6712](https://github.com/rudderlabs/rudder-server/issues/6712)) ([db6b404](https://github.com/rudderlabs/rudder-server/commit/db6b404ed8231b8530d57b35bafa78363f6510f1))
* sync release v1.68.0 to main branch ([#6696](https://github.com/rudderlabs/rudder-server/issues/6696)) ([2785583](https://github.com/rudderlabs/rudder-server/commit/278558392329af124a0058c471a1206b16032e50))
* use release name as etcd namespace ([#6707](https://github.com/rudderlabs/rudder-server/issues/6707)) ([fbf0892](https://github.com/rudderlabs/rudder-server/commit/fbf08928d134191420460dd3752c072e41659d23))

## [1.68.1](https://github.com/rudderlabs/rudder-server/compare/v1.68.0...v1.68.1) (2026-02-18)


### Bug Fixes

* **batchrouter:** klaviyo bulk upload manager tries to update zero-valued job ids in case of failures causing panics ([#6701](https://github.com/rudderlabs/rudder-server/issues/6701)) ([e90b3b7](https://github.com/rudderlabs/rudder-server/commit/e90b3b784585a42214b6644c66a3e9821728db97))

## [1.68.0](https://github.com/rudderlabs/rudder-server/compare/v1.67.0...v1.68.0) (2026-02-16)


### Features

* integrate gateway partition migrator in gw app ([#6636](https://github.com/rudderlabs/rudder-server/issues/6636)) ([64bfec4](https://github.com/rudderlabs/rudder-server/commit/64bfec41ef94319504f0c2733ffc9fd9f09f5c51))
* **jobsdb:** introduce priority pool ([#6645](https://github.com/rudderlabs/rudder-server/issues/6645)) ([035c34a](https://github.com/rudderlabs/rudder-server/commit/035c34a84d6eafa785f1a90232f50302bb7ce62e))
* partition buffer watchdog ([#6656](https://github.com/rudderlabs/rudder-server/issues/6656)) ([fc763d6](https://github.com/rudderlabs/rudder-server/commit/fc763d60747f5ee565317dc33b57e723dca9c90d))
* pickupQueryThrottlingEnabled shouldn't hinder the pipeline's throughput while draining ([#6644](https://github.com/rudderlabs/rudder-server/issues/6644)) ([4a730cb](https://github.com/rudderlabs/rudder-server/commit/4a730cb60906e1bc4596e37955cd30eb043afcdf))
* use database priority pool for partition migrations ([#6666](https://github.com/rudderlabs/rudder-server/issues/6666)) ([240d46d](https://github.com/rudderlabs/rudder-server/commit/240d46ddbbbe1d47e522ca33c75ce9a3906318a9))


### Bug Fixes

* add repositories param for cross-repo dispatch [SEC-58] ([#6665](https://github.com/rudderlabs/rudder-server/issues/6665)) ([d7484dc](https://github.com/rudderlabs/rudder-server/commit/d7484dc862bdaf717fa52bcaf44415dabdf750de))
* kafka test container failing to start with error ([#6684](https://github.com/rudderlabs/rudder-server/issues/6684)) ([17ab3fc](https://github.com/rudderlabs/rudder-server/commit/17ab3fc309dc2dc07bb1dc274af55c06abe4f33e))
* klaviyo failed jobs logic ([#6646](https://github.com/rudderlabs/rudder-server/issues/6646)) ([2ff1091](https://github.com/rudderlabs/rudder-server/commit/2ff109136ac90718043afe06b57a393b10b7829d))
* snowpipe streaming logs ([#6683](https://github.com/rudderlabs/rudder-server/issues/6683)) ([717af74](https://github.com/rudderlabs/rudder-server/commit/717af74e8944bc218361a597f89ea7c9884515ae))
* webhook integration test failing with appsflyer error ([#6678](https://github.com/rudderlabs/rudder-server/issues/6678)) ([4b0f544](https://github.com/rudderlabs/rudder-server/commit/4b0f544ca6b3d704649744908185a9d73d5df1f5))


### Miscellaneous

* add validation on uploadResp before accessing it ([#6667](https://github.com/rudderlabs/rudder-server/issues/6667)) ([42ea88c](https://github.com/rudderlabs/rudder-server/commit/42ea88c8480b477c64fbc7ec4e201ba21e3bc20a))
* bump rudder-go-kit to v0.72.0 ([#6671](https://github.com/rudderlabs/rudder-server/issues/6671)) ([777abdc](https://github.com/rudderlabs/rudder-server/commit/777abdc5f5e2a02079624473947ae025d5d57deb))
* enable gosec security linter ([#6679](https://github.com/rudderlabs/rudder-server/issues/6679)) ([df5e06f](https://github.com/rudderlabs/rudder-server/commit/df5e06f9c997a30e9967adb1fd6e5a0be51b1f6f))
* partition migrators should skip processing already acknowledged requests ([#6670](https://github.com/rudderlabs/rudder-server/issues/6670)) ([3f18a73](https://github.com/rudderlabs/rudder-server/commit/3f18a73a00df10cbddeaad89f91d4fa228bc101e))
* run src hydration test with environment secrets ([#6664](https://github.com/rudderlabs/rudder-server/issues/6664)) ([31bdb37](https://github.com/rudderlabs/rudder-server/commit/31bdb379537a2bb02ddfd107aeb3889428c1a8bb))
* upgrade to duckdb/duckdb-go/v2 v2.5.0 ([#6659](https://github.com/rudderlabs/rudder-server/issues/6659)) ([dd9d17b](https://github.com/rudderlabs/rudder-server/commit/dd9d17b48d3f0cbc04851c18823e166141f51aef))
* upgrade to go 1.26 and include go fix in fmt makefile target ([#6685](https://github.com/rudderlabs/rudder-server/issues/6685)) ([e6f31c6](https://github.com/rudderlabs/rudder-server/commit/e6f31c6609af839962d3c01e26bb1012093f96f6))
* use ecr registry as registry mirror ([#6675](https://github.com/rudderlabs/rudder-server/issues/6675)) ([8262504](https://github.com/rudderlabs/rudder-server/commit/8262504e6dc1804f0add78ce4a50026a3aed481f))

## [1.67.1](https://github.com/rudderlabs/rudder-server/compare/v1.67.0...v1.67.1) (2026-02-16)


### Bug Fixes

* snowpipe streaming logs ([#6683](https://github.com/rudderlabs/rudder-server/issues/6683)) ([f433d82](https://github.com/rudderlabs/rudder-server/commit/f433d82b3c9dc5a3394642da4068ffede39007cd))

## [1.67.0](https://github.com/rudderlabs/rudder-server/compare/v1.66.0...v1.67.0) (2026-02-02)


### Features

* gateway partition migrator ([#6631](https://github.com/rudderlabs/rudder-server/issues/6631)) ([344c85e](https://github.com/rudderlabs/rudder-server/commit/344c85e372357a1c812c8ad959ca6d742b3a50aa))
* integrate processor partition migrator in processor and embedded apps ([#6622](https://github.com/rudderlabs/rudder-server/issues/6622)) ([b5ee878](https://github.com/rudderlabs/rudder-server/commit/b5ee8784d3f06a2c7977dcee9d0009ea782ab02e))
* processor partition migrator watch for new migrations ([#6611](https://github.com/rudderlabs/rudder-server/issues/6611)) ([8bfb2ca](https://github.com/rudderlabs/rudder-server/commit/8bfb2caff8099405259d2baec4610f2309d820cc))
* source node partition migrator ([#6614](https://github.com/rudderlabs/rudder-server/issues/6614)) ([9e8b458](https://github.com/rudderlabs/rudder-server/commit/9e8b458311a00ac0201b6c49fd2df844388dc6a8))
* target node partition migrator ([#6617](https://github.com/rudderlabs/rudder-server/issues/6617)) ([1cffea7](https://github.com/rudderlabs/rudder-server/commit/1cffea771a69f3d935cb600342810143235066ad))
* transformation language support ([#6637](https://github.com/rudderlabs/rudder-server/issues/6637)) ([c989784](https://github.com/rudderlabs/rudder-server/commit/c98978485b53583e67363831b106e619788744d9))


### Bug Fixes

* negative pending events are recorded for destinations after startup ([#6619](https://github.com/rudderlabs/rudder-server/issues/6619)) ([1e43b02](https://github.com/rudderlabs/rudder-server/commit/1e43b0251c1d683202fa1ce7a4ef9736b0fae98d))
* openapi definition validation ([#6643](https://github.com/rudderlabs/rudder-server/issues/6643)) ([905f2ee](https://github.com/rudderlabs/rudder-server/commit/905f2eeab3ee1fe57dcb57944c05c875ba886f96))
* tracking plan causing a panic in case of transformer non 200 status code response ([#6653](https://github.com/rudderlabs/rudder-server/issues/6653)) ([b51ca68](https://github.com/rudderlabs/rudder-server/commit/b51ca681d05b522aec786dca9c303bc8d7f04289))


### Miscellaneous

* cleanup code to push image to dockerhub for rudder-server ent ([#6628](https://github.com/rudderlabs/rudder-server/issues/6628)) ([cf59323](https://github.com/rudderlabs/rudder-server/commit/cf5932321b83f5a37ffa1d0fce21a8bb757f9fb3))
* ecr builds rate limited ([#6657](https://github.com/rudderlabs/rudder-server/issues/6657)) ([59c2edb](https://github.com/rudderlabs/rudder-server/commit/59c2edba6ba319646ba125884ae9acd56f1d5e4d))
* migrate from PAT to GitHub App token (SEC-58) ([#6641](https://github.com/rudderlabs/rudder-server/issues/6641)) ([3c78db1](https://github.com/rudderlabs/rudder-server/commit/3c78db195c71485cd340bdac8a3e5f159dbcfcde))
* sync release v1.66.0 to main branch ([#6618](https://github.com/rudderlabs/rudder-server/issues/6618)) ([c0b9619](https://github.com/rudderlabs/rudder-server/commit/c0b9619193ed3be609a6c33436bea360153ebe03))

## [1.66.1](https://github.com/rudderlabs/rudder-server/compare/v1.66.0...v1.66.1) (2026-01-20)


### Bug Fixes

* negative pending events are recorded for destinations after startup ([#6619](https://github.com/rudderlabs/rudder-server/issues/6619)) ([78b8318](https://github.com/rudderlabs/rudder-server/commit/78b8318ad314f8ea60103b6600298a9c58071bc8))

## [1.66.0](https://github.com/rudderlabs/rudder-server/compare/v1.65.0...v1.66.0) (2026-01-19)


### Features

* handle transformer abort header in source hydration ([#6599](https://github.com/rudderlabs/rudder-server/issues/6599)) ([9d03e8c](https://github.com/rudderlabs/rudder-server/commit/9d03e8c85a16ee54a9678f7964099170135c43c0))
* **jobsdb:** pending events decorator ([#6583](https://github.com/rudderlabs/rudder-server/issues/6583)) ([829820b](https://github.com/rudderlabs/rudder-server/commit/829820bcede85bcb2718d611e7d2018ecc1048d4))


### Bug Fixes

* async destination manager doesn't update job id metadata maps in case of an overflow ([#6608](https://github.com/rudderlabs/rudder-server/issues/6608)) ([b5c3476](https://github.com/rudderlabs/rudder-server/commit/b5c3476c7c99bb311657769f3139e96b12887ac0))
* **destination:** bing ads offline conversion format conversionTime when isHashRequired is false ([#6601](https://github.com/rudderlabs/rudder-server/issues/6601)) ([a80db01](https://github.com/rudderlabs/rudder-server/commit/a80db014c961ccae5df7d7c54f28518e28957775))
* klaviyo bulk upload manager panics after upload error ([#6603](https://github.com/rudderlabs/rudder-server/issues/6603)) ([fba7c0f](https://github.com/rudderlabs/rudder-server/commit/fba7c0f628829e1e4455811f8cdedfc0a05cd09c))


### Miscellaneous

* enforce the use of backoff v5 ([#6607](https://github.com/rudderlabs/rudder-server/issues/6607)) ([3547341](https://github.com/rudderlabs/rudder-server/commit/3547341f83e68a4e3c911ffc727013098f2129ce))
* improve async destination bug logging ([#6594](https://github.com/rudderlabs/rudder-server/issues/6594)) ([5be2de8](https://github.com/rudderlabs/rudder-server/commit/5be2de89857ec342f2ce17ed495b5522e97da77b))
* **jobsdb:** capture custom val in job status and honour it during cache invalidation ([#6575](https://github.com/rudderlabs/rudder-server/issues/6575)) ([6a13a30](https://github.com/rudderlabs/rudder-server/commit/6a13a3041fa61d75037952920715be441747df96))
* remove response rules ([#6612](https://github.com/rudderlabs/rudder-server/issues/6612)) ([a91b2b0](https://github.com/rudderlabs/rudder-server/commit/a91b2b0d7f4f1f6e8d96426eda87aa6833060deb))
* store temp file in subdir for error index and warehouse object storage validation ([#6597](https://github.com/rudderlabs/rudder-server/issues/6597)) ([79fd856](https://github.com/rudderlabs/rudder-server/commit/79fd856dc75b5ae63b272fa761e337b92bec472c))
* sync release v1.65.0 to main branch ([#6593](https://github.com/rudderlabs/rudder-server/issues/6593)) ([84a39b7](https://github.com/rudderlabs/rudder-server/commit/84a39b70aefaf42d0f2327d94e93d53478ffdd9b))

## [1.65.3](https://github.com/rudderlabs/rudder-server/compare/v1.65.2...v1.65.3) (2026-01-14)


### Bug Fixes

* async destination manager doesn't update job id metadata maps in case of an overflow ([#6608](https://github.com/rudderlabs/rudder-server/issues/6608)) ([920a995](https://github.com/rudderlabs/rudder-server/commit/920a995fa1dd2411cb9da655a16f961be0070523))

## [1.65.2](https://github.com/rudderlabs/rudder-server/compare/v1.65.1...v1.65.2) (2026-01-13)


### Bug Fixes

* klaviyo bulk upload manager panics after upload error ([#6603](https://github.com/rudderlabs/rudder-server/issues/6603)) ([41ae4bb](https://github.com/rudderlabs/rudder-server/commit/41ae4bbd919314d8a3263faddb1ad88e5834dfad))

## [1.65.1](https://github.com/rudderlabs/rudder-server/compare/v1.65.0...v1.65.1) (2026-01-08)


### Miscellaneous

* improve async destination bug logging ([#6594](https://github.com/rudderlabs/rudder-server/issues/6594)) ([c02c6f0](https://github.com/rudderlabs/rudder-server/commit/c02c6f0a54d35bc826ee46c5fe1136930e07be08))

## [1.65.0](https://github.com/rudderlabs/rudder-server/compare/v1.64.0...v1.65.0) (2026-01-07)


### Features

* add error index reporting for source hydration stage ([#6573](https://github.com/rudderlabs/rudder-server/issues/6573)) ([c0867d9](https://github.com/rudderlabs/rudder-server/commit/c0867d9960c2d6b549a96d28dccf0eb509d67974))
* add support for pushing image to ecr ([#6567](https://github.com/rudderlabs/rudder-server/issues/6567)) ([2c9b143](https://github.com/rudderlabs/rudder-server/commit/2c9b143ef3fbf5a071016daf0d9816fd418489b2))
* jobsdb partition buffer flush and switchover ([#6559](https://github.com/rudderlabs/rudder-server/issues/6559)) ([b87c406](https://github.com/rudderlabs/rudder-server/commit/b87c406b16e64b477e8fc086c3f7b87e984b36dc))
* jobsdb partition buffer store decorator ([#6551](https://github.com/rudderlabs/rudder-server/issues/6551)) ([9d36aec](https://github.com/rudderlabs/rudder-server/commit/9d36aec21852b8aa02f1b9863c8c1930a240179a))
* **jobsdb:** partition id filters in get query params ([#6531](https://github.com/rudderlabs/rudder-server/issues/6531)) ([022fe65](https://github.com/rudderlabs/rudder-server/commit/022fe656645195e796bff47e8af836a6df60f7a2))
* managing buffered partitions in jobsdb partition buffer ([#6544](https://github.com/rudderlabs/rudder-server/issues/6544)) ([89fd603](https://github.com/rudderlabs/rudder-server/commit/89fd60390b22301003c05ff28e58e51d79b53547))
* partition migration grpc server, client and job executor ([#6568](https://github.com/rudderlabs/rudder-server/issues/6568)) ([3a9b242](https://github.com/rudderlabs/rudder-server/commit/3a9b2425114e0ab88c4f214971380364d7b92e61))


### Bug Fixes

* add ENTERPRISE_TOKEN to Docker build workflows ([#6590](https://github.com/rudderlabs/rudder-server/issues/6590)) ([7f8a95e](https://github.com/rudderlabs/rudder-server/commit/7f8a95e57d812aa6eb80214577f6e95271daa2fa))
* add race condition suffix for master branch ([#6582](https://github.com/rudderlabs/rudder-server/issues/6582)) ([65d1813](https://github.com/rudderlabs/rudder-server/commit/65d18135f251df82d4ef398a1ef7496337c6d976))
* async destination framework doesn't return all importing jobs ([#6578](https://github.com/rudderlabs/rudder-server/issues/6578)) ([05a2ee9](https://github.com/rudderlabs/rudder-server/commit/05a2ee97fa96e190b3899069a8266062f919eabf))
* handle ctx cancellation during source hydration ([#6555](https://github.com/rudderlabs/rudder-server/issues/6555)) ([77b94a4](https://github.com/rudderlabs/rudder-server/commit/77b94a4d72ad177bebccdcfed0d8991f7bedd63e))
* handle oauth empty secret case ([#6540](https://github.com/rudderlabs/rudder-server/issues/6540)) ([95af013](https://github.com/rudderlabs/rudder-server/commit/95af01354a1682a1f36980a05b473d7082eef342))
* reporting race condition between flusher and syncer ([#6585](https://github.com/rudderlabs/rudder-server/issues/6585)) ([00f7e4f](https://github.com/rudderlabs/rudder-server/commit/00f7e4f63e79143bfc0bc34887823cf65955dbc5))
* transform conversionValue to string before upload for binga ads offline conversion ([#6562](https://github.com/rudderlabs/rudder-server/issues/6562)) ([072548d](https://github.com/rudderlabs/rudder-server/commit/072548d92410f9a7c666ef3e0d61be4d0d6d8e10))
* unhandled column type error in snowflake streaming ([#6571](https://github.com/rudderlabs/rudder-server/issues/6571)) ([7aed657](https://github.com/rudderlabs/rudder-server/commit/7aed65748be85f7c57af7a71fdb9072cc240b5ef))


### Miscellaneous

* enhance source hydration client retry config ([#6584](https://github.com/rudderlabs/rudder-server/issues/6584)) ([b99eee6](https://github.com/rudderlabs/rudder-server/commit/b99eee6531d675804be2a4f4ec106f37662ebc62))
* **jobsdb:** cache should not be invalidated when adding a read excluded partition ([#6554](https://github.com/rudderlabs/rudder-server/issues/6554)) ([430f06b](https://github.com/rudderlabs/rudder-server/commit/430f06b5c5f788e4d04374999f195a3a35bc7d06))
* **jobsdb:** extend no results cache to support partition ids ([#6529](https://github.com/rudderlabs/rudder-server/issues/6529)) ([8b2385e](https://github.com/rudderlabs/rudder-server/commit/8b2385ef936dcc1033fdbe53fd8f10c080980cee))
* refactor async destination job metadata capturing ([#6528](https://github.com/rudderlabs/rudder-server/issues/6528)) ([167cafa](https://github.com/rudderlabs/rudder-server/commit/167cafa6c215d2f3e399642d5f4418a1c30e5b21))
* sync release v1.64.0 to main branch ([#6547](https://github.com/rudderlabs/rudder-server/issues/6547)) ([418c453](https://github.com/rudderlabs/rudder-server/commit/418c4535511b1cd84f0e14e25214d6daf5fe0c0d))
* warehouse health logs ([#6569](https://github.com/rudderlabs/rudder-server/issues/6569)) ([afcbc39](https://github.com/rudderlabs/rudder-server/commit/afcbc39c32fdb248711c82b642387f4310e466d3))

## [1.64.1](https://github.com/rudderlabs/rudder-server/compare/v1.64.0...v1.64.1) (2025-12-05)


### Bug Fixes

* handle ctx cancellation during source hydration ([#6555](https://github.com/rudderlabs/rudder-server/issues/6555)) ([befd559](https://github.com/rudderlabs/rudder-server/commit/befd559d338d6161b1a6df78f544cd0aa2e88fe2))

## [1.64.0](https://github.com/rudderlabs/rudder-server/compare/v1.63.0...v1.64.0) (2025-12-03)


### Features

* add a new processor stage for source hydration ([#6481](https://github.com/rudderlabs/rudder-server/issues/6481)) ([56dc15e](https://github.com/rudderlabs/rudder-server/commit/56dc15e2cbe89461f7201332d755672cc6dca8b2))
* add reporting for failed hydration events ([#6521](https://github.com/rudderlabs/rudder-server/issues/6521)) ([eda76fb](https://github.com/rudderlabs/rudder-server/commit/eda76fb23dbc90d585f2fdda54bff0dd8bace6cc))
* **jobsdb:** introduce partition_id column ([#6502](https://github.com/rudderlabs/rudder-server/issues/6502)) ([f73a8e3](https://github.com/rudderlabs/rudder-server/commit/f73a8e3c5ca106a4b36643c2c020be37dd9598ac))
* **jobsdb:** read excluded partition management ([#6520](https://github.com/rudderlabs/rudder-server/issues/6520)) ([26b2661](https://github.com/rudderlabs/rudder-server/commit/26b2661052fb81e1f6f2da0696e4f042ef152225))
* onboard salesforce bulk upload ([#6527](https://github.com/rudderlabs/rudder-server/issues/6527)) ([b80a512](https://github.com/rudderlabs/rudder-server/commit/b80a512f2e363acd035f09957ed19557f5bc648c))


### Bug Fixes

* error handling in getReports for error detail reporting ([#6517](https://github.com/rudderlabs/rudder-server/issues/6517)) ([5824bac](https://github.com/rudderlabs/rudder-server/commit/5824baced6125a549c887d0138fd4b76a69dd92c))
* **jobsdb:** system panics with error column jobs.partition_id does not exist ([#6523](https://github.com/rudderlabs/rudder-server/issues/6523)) ([95f7cb9](https://github.com/rudderlabs/rudder-server/commit/95f7cb98153061fac781974d0d04544a1b677791))
* keydb connection pool ([#6506](https://github.com/rudderlabs/rudder-server/issues/6506)) ([112166e](https://github.com/rudderlabs/rudder-server/commit/112166e6d1ffe4b6c12db9b609a270a2b19f9d9d))
* rsources stats deadlock with two syncs from the same source and second one dropping jobs ([#6511](https://github.com/rudderlabs/rudder-server/issues/6511)) ([d467c1a](https://github.com/rudderlabs/rudder-server/commit/d467c1a2a710a3f9f8b6c9f255af25a7754a4bd5))
* worker job buffer increased memory requirements causing excessive cpu for garbage collection ([#6500](https://github.com/rudderlabs/rudder-server/issues/6500)) ([148442e](https://github.com/rudderlabs/rudder-server/commit/148442e6026b34fce6ae6392dbb189f428828bdd))


### Miscellaneous

* capture parameter labels in jobsdb update job status stats ([#6495](https://github.com/rudderlabs/rudder-server/issues/6495)) ([0b868c1](https://github.com/rudderlabs/rudder-server/commit/0b868c18f053cc9c100b09369c499f0b4fedb837))
* cleanup internal batch validator and enrichment flags ([#6530](https://github.com/rudderlabs/rudder-server/issues/6530)) ([6b065a0](https://github.com/rudderlabs/rudder-server/commit/6b065a0c65e7c2cd592394a1e425a8df349f197b))
* cleanup lingering temporary export files upon suppression backup service startup ([#6493](https://github.com/rudderlabs/rudder-server/issues/6493)) ([6c0493e](https://github.com/rudderlabs/rudder-server/commit/6c0493e2a8fd5ba0bc8ec11580fef294f5f2ef5a))
* **jobsdb:** disabling partitioning by default ([#6543](https://github.com/rudderlabs/rudder-server/issues/6543)) ([3df0403](https://github.com/rudderlabs/rudder-server/commit/3df04038806d1afed51df33550d9fc1b95202b20))
* read partition id from message properties and propagate it to router jobs ([#6518](https://github.com/rudderlabs/rudder-server/issues/6518)) ([bb57fa5](https://github.com/rudderlabs/rudder-server/commit/bb57fa5a31e972be5c65153495559e8694931a9b))
* update build-scan-push-action version to 1.8.2 ([#6508](https://github.com/rudderlabs/rudder-server/issues/6508)) ([700ff80](https://github.com/rudderlabs/rudder-server/commit/700ff806beaf038ab9a3e6d7b27e8c7d1e1507db))
* update rudder-go-kit and refactor signal context handling ([#6501](https://github.com/rudderlabs/rudder-server/issues/6501)) ([488ba89](https://github.com/rudderlabs/rudder-server/commit/488ba8939bf99b3e8d265911f76393d0341cf5f5))
* watch and update memory limits periodically ([#6519](https://github.com/rudderlabs/rudder-server/issues/6519)) ([791c8ca](https://github.com/rudderlabs/rudder-server/commit/791c8cafa40cb116ffcb9514fb7d9b96616e7d29))

## [1.63.3](https://github.com/rudderlabs/rudder-server/compare/v1.63.2...v1.63.3) (2025-11-20)


### Bug Fixes

* rsources stats deadlock with two syncs from the same source and second one dropping jobs ([#6511](https://github.com/rudderlabs/rudder-server/issues/6511)) ([5e54c2b](https://github.com/rudderlabs/rudder-server/commit/5e54c2bb8eb3c6fd1d4c2c2c326d12e14dc330d0))

## [1.63.2](https://github.com/rudderlabs/rudder-server/compare/v1.63.1...v1.63.2) (2025-11-20)


### Bug Fixes

* keydb connection pool ([#6506](https://github.com/rudderlabs/rudder-server/issues/6506)) ([6da9443](https://github.com/rudderlabs/rudder-server/commit/6da94435079c76a96ef6590194db0ac6076aede1))

## [1.63.1](https://github.com/rudderlabs/rudder-server/compare/v1.63.0...v1.63.1) (2025-11-17)


### Bug Fixes

* worker job buffer increased memory requirements causing excessive cpu for garbage collection ([#6500](https://github.com/rudderlabs/rudder-server/issues/6500)) ([26843ca](https://github.com/rudderlabs/rudder-server/commit/26843ca38685ed7cb80a2376d2bb140af34ba777))

## [1.63.0](https://github.com/rudderlabs/rudder-server/compare/v1.62.0...v1.63.0) (2025-11-11)


### Features

* **router:** dynamic sizing of worker job buffers ([#6463](https://github.com/rudderlabs/rudder-server/issues/6463)) ([5b2e519](https://github.com/rudderlabs/rudder-server/commit/5b2e51942d35e46911dab7174bdbf0b20949c288))


### Bug Fixes

* max procs defaults ([#6473](https://github.com/rudderlabs/rudder-server/issues/6473)) ([48f9cfd](https://github.com/rudderlabs/rudder-server/commit/48f9cfde6f51a9d0aef2c047634ec4d658070ff0))
* max procs defaults ([#6473](https://github.com/rudderlabs/rudder-server/issues/6473)) ([3d2026c](https://github.com/rudderlabs/rudder-server/commit/3d2026ccbfcba1f3ba4d0241e255b8ff84dcdfd4))
* pending batch router jobs for disabled destinations are not being aborted ([#6477](https://github.com/rudderlabs/rudder-server/issues/6477)) ([8effa78](https://github.com/rudderlabs/rudder-server/commit/8effa783e267f69d589e9e7eba7393ed1317af8e))
* remove source labels in repo query stats ([#6483](https://github.com/rudderlabs/rudder-server/issues/6483)) ([48f9cfd](https://github.com/rudderlabs/rudder-server/commit/48f9cfde6f51a9d0aef2c047634ec4d658070ff0))
* use type field from payload to check if event is blocked ([#6487](https://github.com/rudderlabs/rudder-server/issues/6487)) ([5ba053f](https://github.com/rudderlabs/rudder-server/commit/5ba053f3444fc08c46bf45847d674a43453b7348))


### Miscellaneous

* apply security best practices from step security ([#6462](https://github.com/rudderlabs/rudder-server/issues/6462)) ([a860128](https://github.com/rudderlabs/rudder-server/commit/a860128cbf714c6551bedee49a8b89451b747d1f))
* emit filtered metrics from all non-ut stages and clean up diff metrics ([#6485](https://github.com/rudderlabs/rudder-server/issues/6485)) ([399c4c6](https://github.com/rudderlabs/rudder-server/commit/399c4c6ae010b40f7e45dd8569e2dc02c3bb76f9))
* refactor processor to move archival in a preprocess stage ([#6470](https://github.com/rudderlabs/rudder-server/issues/6470)) ([8634c3f](https://github.com/rudderlabs/rudder-server/commit/8634c3f0d4fc9259e6937d761c1f4c407a9355ba))
* remove oauth status toggling ([#6492](https://github.com/rudderlabs/rudder-server/issues/6492)) ([45e5dba](https://github.com/rudderlabs/rudder-server/commit/45e5dba66bce1314ba7fb5785671ad6afd683aa2))
* sync release v1.62.0 to main branch ([#6472](https://github.com/rudderlabs/rudder-server/issues/6472)) ([65db4ee](https://github.com/rudderlabs/rudder-server/commit/65db4ee97365f534c7ae3e7d36ea0c10dd6b1215))

## [1.62.2](https://github.com/rudderlabs/rudder-server/compare/v1.62.1...v1.62.2) (2025-11-05)


### Bug Fixes

* remove source labels in repo query stats ([#6483](https://github.com/rudderlabs/rudder-server/issues/6483)) ([cced7ae](https://github.com/rudderlabs/rudder-server/commit/cced7ae97991e515bbbaf36b0a19e2d2081313b7))

## [1.62.1](https://github.com/rudderlabs/rudder-server/compare/v1.62.0...v1.62.1) (2025-10-28)


### Bug Fixes

* max procs defaults ([#6473](https://github.com/rudderlabs/rudder-server/issues/6473)) ([4422305](https://github.com/rudderlabs/rudder-server/commit/4422305541252b1330a4e898a457331d7fc4097a))

## [1.62.0](https://github.com/rudderlabs/rudder-server/compare/v1.61.0...v1.62.0) (2025-10-27)


### Features

* introduce circuit breakers for oauth ([#6411](https://github.com/rudderlabs/rudder-server/issues/6411)) ([b9ed172](https://github.com/rudderlabs/rudder-server/commit/b9ed172168c00a50a46fa8aa055181c747372e13))


### Bug Fixes

* deltalake fetch table attributes ([#6455](https://github.com/rudderlabs/rudder-server/issues/6455)) ([49907dc](https://github.com/rudderlabs/rudder-server/commit/49907dc1c7370450bd0efa9ff5c5e50209d0714f))
* destination namespaces api to contain tablename filter ([#6388](https://github.com/rudderlabs/rudder-server/issues/6388)) ([61cffa4](https://github.com/rudderlabs/rudder-server/commit/61cffa4d980073327d9b7590eb8fd86ec7fef07c))
* repo cardinatlity for warehouse queries ([#6451](https://github.com/rudderlabs/rudder-server/issues/6451)) ([ac9adc4](https://github.com/rudderlabs/rudder-server/commit/ac9adc4d25ff7dc7636c6860fbe4967cc8508b0e))


### Miscellaneous

* always emit transformer_outgoing_request_latency metric ([#6454](https://github.com/rudderlabs/rudder-server/issues/6454)) ([33b742c](https://github.com/rudderlabs/rudder-server/commit/33b742c59c42120b85e62c1818cb760bf3fcdbb4))
* avoid scanning all schemas and use limit 1 ([#6396](https://github.com/rudderlabs/rudder-server/issues/6396)) ([8bb69ee](https://github.com/rudderlabs/rudder-server/commit/8bb69eebae77d677fe00c4cc4a6a88445bcb7111))
* bump rudder-go-kit to 0.63.4 ([#6457](https://github.com/rudderlabs/rudder-server/issues/6457)) ([d499351](https://github.com/rudderlabs/rudder-server/commit/d4993517bfc6d5f17c3458486eca9e9d1b0181b5))
* cleanup Avoid using beigntx within repo package and instead use WithTx. ([#6389](https://github.com/rudderlabs/rudder-server/issues/6389)) ([21b7129](https://github.com/rudderlabs/rudder-server/commit/21b7129a9113bc879c8453e0eb6b4c90a0335235))
* improve cron tracker ([#6397](https://github.com/rudderlabs/rudder-server/issues/6397)) ([82407f4](https://github.com/rudderlabs/rudder-server/commit/82407f483b63ee1f143eff0d9318053a9c8310e8))
* improve logging reporting event name trimming  ([#6424](https://github.com/rudderlabs/rudder-server/issues/6424)) ([ce4d56d](https://github.com/rudderlabs/rudder-server/commit/ce4d56d1e9c996d96740e9b7df8e5d64d3a9312d))
* improve pending uploads ([#6399](https://github.com/rudderlabs/rudder-server/issues/6399)) ([717f6a6](https://github.com/rudderlabs/rudder-server/commit/717f6a6a6e2bb5e77866748f0e80a70cb27a6343))
* improve populate table level schemas ([#6395](https://github.com/rudderlabs/rudder-server/issues/6395)) ([a0aa222](https://github.com/rudderlabs/rudder-server/commit/a0aa222c896f5615a8080b10770eb9ceaf39ef0c))
* improve table level schemas ([#6398](https://github.com/rudderlabs/rudder-server/issues/6398)) ([a2d3786](https://github.com/rudderlabs/rudder-server/commit/a2d3786985515f5010927b14504b7ca3f87265dc))
* remove monitor database ([#6393](https://github.com/rudderlabs/rudder-server/issues/6393)) ([a02c218](https://github.com/rudderlabs/rudder-server/commit/a02c21868e5e5dfc3e4c669c0c18aed8879952c8))
* remove unused oauthV2Enabled logger ([#6465](https://github.com/rudderlabs/rudder-server/issues/6465)) ([bf55861](https://github.com/rudderlabs/rudder-server/commit/bf55861c8fd290aa44ada01c9da64896886343d8))
* retaining both pickup query throttling configuration key options ([#6453](https://github.com/rudderlabs/rudder-server/issues/6453)) ([a51f395](https://github.com/rudderlabs/rudder-server/commit/a51f395c42f7f1daa93e392f63239ce5af729e1a))
* **router:** pickup query throttling should be enabled by default ([#6447](https://github.com/rudderlabs/rudder-server/issues/6447)) ([ff18dde](https://github.com/rudderlabs/rudder-server/commit/ff18dde9f77e1d6b54dc03a9e904edd68cf002f6))
* security improvements  ([#6430](https://github.com/rudderlabs/rudder-server/issues/6430)) ([ce4d56d](https://github.com/rudderlabs/rudder-server/commit/ce4d56d1e9c996d96740e9b7df8e5d64d3a9312d))
* simplify pickup throttling configuration ([#6460](https://github.com/rudderlabs/rudder-server/issues/6460)) ([7fb035b](https://github.com/rudderlabs/rudder-server/commit/7fb035b09e7d50e1bb37830421459539b5e13f58))
* unused dependencies ([#6392](https://github.com/rudderlabs/rudder-server/issues/6392)) ([8e585b7](https://github.com/rudderlabs/rudder-server/commit/8e585b749258f9304afd89422de0752c23fe7a8a))
* use org-wide docker registry mirror configuration ([#6444](https://github.com/rudderlabs/rudder-server/issues/6444)) ([f714b32](https://github.com/rudderlabs/rudder-server/commit/f714b322d069831845087dfe2f8c949da383b15b))
* using go-kit maxprocs ([#6433](https://github.com/rudderlabs/rudder-server/issues/6433)) ([674ab55](https://github.com/rudderlabs/rudder-server/commit/674ab5573fc332fff8bb800405fba841fe51501f))

## [1.61.1](https://github.com/rudderlabs/rudder-server/compare/v1.61.0...v1.61.1) (2025-10-23)


### Bug Fixes

* deltalake fetch table attributes ([#6455](https://github.com/rudderlabs/rudder-server/issues/6455)) ([c34b061](https://github.com/rudderlabs/rudder-server/commit/c34b0619ac593e168782a012c5dbb5d6d468d855))

## [1.61.0](https://github.com/rudderlabs/rudder-server/compare/v1.59.0...v1.61.0) (2025-10-15)


### Features

* **processor:** configurable delay option for event processing ([#6376](https://github.com/rudderlabs/rudder-server/issues/6376)) ([14a14b5](https://github.com/rudderlabs/rudder-server/commit/14a14b54cd15fae86804a396deccbe463e62eae5))
* **router:** jobsdb pickup query batch size adapting to throttling limit ([#6338](https://github.com/rudderlabs/rudder-server/issues/6338)) ([c38b971](https://github.com/rudderlabs/rudder-server/commit/c38b9717dfa2beca4fc79675e3a5abe7b0e90725))


### Bug Fixes

* add outgoing metrics to proxy flow ([#6355](https://github.com/rudderlabs/rudder-server/issues/6355)) ([23a5c81](https://github.com/rudderlabs/rudder-server/commit/23a5c813b8c2d6c71b776260a5e687bf8e3e5abb))
* aws session config region ([#6354](https://github.com/rudderlabs/rudder-server/issues/6354)) ([23a5c81](https://github.com/rudderlabs/rudder-server/commit/23a5c813b8c2d6c71b776260a5e687bf8e3e5abb))
* dedup gauge ([#6359](https://github.com/rudderlabs/rudder-server/issues/6359)) ([a562df4](https://github.com/rudderlabs/rudder-server/commit/a562df4fc63c99850864a188298d51696c0038e9))
* improve HTML error extractration and truncation limits ([#6421](https://github.com/rudderlabs/rudder-server/issues/6421)) ([9611096](https://github.com/rudderlabs/rudder-server/commit/96110967762e4db3a57bc31a21b00b5426fc08ce))
* keydb consistent hashing ([#6403](https://github.com/rudderlabs/rudder-server/issues/6403)) ([f4a05ca](https://github.com/rudderlabs/rudder-server/commit/f4a05ca918db52b75f3e2233f8752dec013be453))
* keydb consistent hashing ([#6403](https://github.com/rudderlabs/rudder-server/issues/6403)) ([8321864](https://github.com/rudderlabs/rudder-server/commit/8321864ed9a60aaeff65a679137644c201564264))
* keydb consistent hashing ([#6403](https://github.com/rudderlabs/rudder-server/issues/6403)) ([472e529](https://github.com/rudderlabs/rudder-server/commit/472e529667b75af563a1859a30013657fad07d07))
* keydb grpc config ([#6370](https://github.com/rudderlabs/rudder-server/issues/6370)) ([cf04743](https://github.com/rudderlabs/rudder-server/commit/cf04743ccb7be76648aa9493b4e9b21f9844dcfe))
* missing keydb client stats ([#6360](https://github.com/rudderlabs/rudder-server/issues/6360)) ([c42e5c8](https://github.com/rudderlabs/rudder-server/commit/c42e5c86a9215dd5e929f17faff885d917c92313))
* naming collision in redis throttling configuration ([#6365](https://github.com/rudderlabs/rudder-server/issues/6365)) ([4f87afb](https://github.com/rudderlabs/rudder-server/commit/4f87afbeab52464f247a8b6eda8f368fe46d16b9))
* reporting event name trimming configuration ([#6417](https://github.com/rudderlabs/rudder-server/issues/6417)) ([f4a05ca](https://github.com/rudderlabs/rudder-server/commit/f4a05ca918db52b75f3e2233f8752dec013be453))
* save webhook failures ([#6409](https://github.com/rudderlabs/rudder-server/issues/6409)) ([27d3de3](https://github.com/rudderlabs/rudder-server/commit/27d3de357df854d4a93e5d6f0b4ea678f79d7ad2))
* set table type to external for glue ([#6386](https://github.com/rudderlabs/rudder-server/issues/6386)) ([9017582](https://github.com/rudderlabs/rudder-server/commit/901758283a5f3e6d562f3509214302d37a2841f9))
* ut mirroring tests ([#6341](https://github.com/rudderlabs/rudder-server/issues/6341)) ([51dd4f7](https://github.com/rudderlabs/rudder-server/commit/51dd4f7821503cd7277114fbdbabbe7fe444eb6b))
* **warehouse:** alter namespace col size ([#6379](https://github.com/rudderlabs/rudder-server/issues/6379)) ([fbba498](https://github.com/rudderlabs/rudder-server/commit/fbba498f6fcf04f376b635de741dcd0d4270b4ac))
* **warehouse:** int to float datatype handling ([#6416](https://github.com/rudderlabs/rudder-server/issues/6416)) ([f4a05ca](https://github.com/rudderlabs/rudder-server/commit/f4a05ca918db52b75f3e2233f8752dec013be453))
* **warehouse:** skip extract async job failing test ([#6378](https://github.com/rudderlabs/rudder-server/issues/6378)) ([89a4d1e](https://github.com/rudderlabs/rudder-server/commit/89a4d1e5f2f6d1e84e24b8cc4ee3f580b40c04ff))
* **warehouse:** skip users table for duplicates check in staging file ([#6422](https://github.com/rudderlabs/rudder-server/issues/6422)) ([8315e4e](https://github.com/rudderlabs/rudder-server/commit/8315e4eb00a586350dc1e36f297f056561c51078))


### Miscellaneous

* add authentication to reporting client ([#6384](https://github.com/rudderlabs/rudder-server/issues/6384)) ([502d2b0](https://github.com/rudderlabs/rudder-server/commit/502d2b0acbbd12a37801a97cd12598ec5dc1990c))
* add explicit permissions for workflows ([#6381](https://github.com/rudderlabs/rudder-server/issues/6381)) ([1d22623](https://github.com/rudderlabs/rudder-server/commit/1d22623505e2a1c759c8cd5a7dd84c82996e3deb))
* add readme for async destinaiton module ([#6356](https://github.com/rudderlabs/rudder-server/issues/6356)) ([cc80333](https://github.com/rudderlabs/rudder-server/commit/cc8033316a83c0eb0b69763e523d1b1c9f2b01c6))
* apply security best practices ([#6428](https://github.com/rudderlabs/rudder-server/issues/6428)) ([49b1288](https://github.com/rudderlabs/rudder-server/commit/49b128851a437d5c40c2f822ee1344943f55a662))
* change config key for pickupQueryThrottlingEnabled ([#6427](https://github.com/rudderlabs/rudder-server/issues/6427)) ([b82ec25](https://github.com/rudderlabs/rudder-server/commit/b82ec25013a8dc8acbc896a5adce8d16bbda988c))
* change release to 1.61.0 ([#6437](https://github.com/rudderlabs/rudder-server/issues/6437)) ([b89d17a](https://github.com/rudderlabs/rudder-server/commit/b89d17a5452bcb7baf27ec2a95f7bb103e73f5e0))
* cleanup enableOptimizedConnectionDetailsKey flag from processor ([#6383](https://github.com/rudderlabs/rudder-server/issues/6383)) ([770c3fe](https://github.com/rudderlabs/rudder-server/commit/770c3fec043f98da4bb5c3c5b2970e1f9c5cdd55))
* cleanup unused reporting client code after migrating to commonclient ([#6385](https://github.com/rudderlabs/rudder-server/issues/6385)) ([2dd4c49](https://github.com/rudderlabs/rudder-server/commit/2dd4c4917079f63b053103f5ede66c2c17a76f74))
* configurable event name trimming for reporting ([#6394](https://github.com/rudderlabs/rudder-server/issues/6394)) ([e757fa8](https://github.com/rudderlabs/rudder-server/commit/e757fa8115254c32b6ce6d9c9fe2e9c6f1000326))
* oauth service ([#6387](https://github.com/rudderlabs/rudder-server/issues/6387)) ([caba16d](https://github.com/rudderlabs/rudder-server/commit/caba16ded3bddfd047ac53d8eb6ab16fa2ee4fe9))
* release 1.60.0 ([#6390](https://github.com/rudderlabs/rudder-server/issues/6390)) ([c461070](https://github.com/rudderlabs/rudder-server/commit/c4610707041a796498b75b034a7035523f717d41))
* remove deprecated throttling configuration keys ([#6377](https://github.com/rudderlabs/rudder-server/issues/6377)) ([8d667b7](https://github.com/rudderlabs/rudder-server/commit/8d667b7307c16f959d46cc345bc1be3784ab58b9))
* skip building images for debendabot ([#6425](https://github.com/rudderlabs/rudder-server/issues/6425)) ([3cbc422](https://github.com/rudderlabs/rudder-server/commit/3cbc422282077e5544c731cc4038bd3f77e134a2))
* upgrade build-scan-push-action to v1.8.0 ([#6350](https://github.com/rudderlabs/rudder-server/issues/6350)) ([51dd4f7](https://github.com/rudderlabs/rudder-server/commit/51dd4f7821503cd7277114fbdbabbe7fe444eb6b))

## [1.60.1](https://github.com/rudderlabs/rudder-server/compare/v1.60.0...v1.60.1) (2025-10-07)


### Bug Fixes

* reporting event name trimming configuration ([#6417](https://github.com/rudderlabs/rudder-server/issues/6417)) ([0b82f6c](https://github.com/rudderlabs/rudder-server/commit/0b82f6ca754b7889f9c527274aa0f9ce05987295))
* **warehouse:** int to float datatype handling ([#6416](https://github.com/rudderlabs/rudder-server/issues/6416)) ([721d186](https://github.com/rudderlabs/rudder-server/commit/721d186c1c6d10f36f27ddc85e502cd4a5cba72d))

## [1.60.0](https://github.com/rudderlabs/rudder-server/compare/v1.59.0...v1.60.0) (2025-09-30)


### Features

* **router:** jobsdb pickup query batch size adapting to throttling limit ([#6338](https://github.com/rudderlabs/rudder-server/issues/6338)) ([c38b971](https://github.com/rudderlabs/rudder-server/commit/c38b9717dfa2beca4fc79675e3a5abe7b0e90725))


### Bug Fixes

* add outgoing metrics to proxy flow ([#6355](https://github.com/rudderlabs/rudder-server/issues/6355)) ([23a5c81](https://github.com/rudderlabs/rudder-server/commit/23a5c813b8c2d6c71b776260a5e687bf8e3e5abb))
* aws session config region ([#6354](https://github.com/rudderlabs/rudder-server/issues/6354)) ([23a5c81](https://github.com/rudderlabs/rudder-server/commit/23a5c813b8c2d6c71b776260a5e687bf8e3e5abb))
* dedup gauge ([#6359](https://github.com/rudderlabs/rudder-server/issues/6359)) ([a562df4](https://github.com/rudderlabs/rudder-server/commit/a562df4fc63c99850864a188298d51696c0038e9))
* keydb consistent hashing ([#6403](https://github.com/rudderlabs/rudder-server/issues/6403)) ([3ee79b2](https://github.com/rudderlabs/rudder-server/commit/3ee79b243c9524267da6cff620f95cc9d6d6cb24))
* keydb grpc config ([#6370](https://github.com/rudderlabs/rudder-server/issues/6370)) ([cf04743](https://github.com/rudderlabs/rudder-server/commit/cf04743ccb7be76648aa9493b4e9b21f9844dcfe))
* missing keydb client stats ([#6360](https://github.com/rudderlabs/rudder-server/issues/6360)) ([c42e5c8](https://github.com/rudderlabs/rudder-server/commit/c42e5c86a9215dd5e929f17faff885d917c92313))
* naming collision in redis throttling configuration ([#6365](https://github.com/rudderlabs/rudder-server/issues/6365)) ([4f87afb](https://github.com/rudderlabs/rudder-server/commit/4f87afbeab52464f247a8b6eda8f368fe46d16b9))
* set table type to external for glue ([#6386](https://github.com/rudderlabs/rudder-server/issues/6386)) ([9017582](https://github.com/rudderlabs/rudder-server/commit/901758283a5f3e6d562f3509214302d37a2841f9))
* ut mirroring tests ([#6341](https://github.com/rudderlabs/rudder-server/issues/6341)) ([51dd4f7](https://github.com/rudderlabs/rudder-server/commit/51dd4f7821503cd7277114fbdbabbe7fe444eb6b))
* **warehouse:** alter namespace col size ([#6379](https://github.com/rudderlabs/rudder-server/issues/6379)) ([fbba498](https://github.com/rudderlabs/rudder-server/commit/fbba498f6fcf04f376b635de741dcd0d4270b4ac))
* **warehouse:** skip extract async job failing test ([#6378](https://github.com/rudderlabs/rudder-server/issues/6378)) ([89a4d1e](https://github.com/rudderlabs/rudder-server/commit/89a4d1e5f2f6d1e84e24b8cc4ee3f580b40c04ff))


### Miscellaneous

* add authentication to reporting client ([#6384](https://github.com/rudderlabs/rudder-server/issues/6384)) ([502d2b0](https://github.com/rudderlabs/rudder-server/commit/502d2b0acbbd12a37801a97cd12598ec5dc1990c))
* add explicit permissions for workflows ([#6381](https://github.com/rudderlabs/rudder-server/issues/6381)) ([1d22623](https://github.com/rudderlabs/rudder-server/commit/1d22623505e2a1c759c8cd5a7dd84c82996e3deb))
* add readme for async destinaiton module ([#6356](https://github.com/rudderlabs/rudder-server/issues/6356)) ([cc80333](https://github.com/rudderlabs/rudder-server/commit/cc8033316a83c0eb0b69763e523d1b1c9f2b01c6))
* configurable event name trimming for reporting ([#6394](https://github.com/rudderlabs/rudder-server/issues/6394)) ([7628efa](https://github.com/rudderlabs/rudder-server/commit/7628efaac005d3c8e1a7efa37456e1f8b3608ccd))
* remove deprecated throttling configuration keys ([#6377](https://github.com/rudderlabs/rudder-server/issues/6377)) ([8d667b7](https://github.com/rudderlabs/rudder-server/commit/8d667b7307c16f959d46cc345bc1be3784ab58b9))
* upgrade build-scan-push-action to v1.8.0 ([#6350](https://github.com/rudderlabs/rudder-server/issues/6350)) ([51dd4f7](https://github.com/rudderlabs/rudder-server/commit/51dd4f7821503cd7277114fbdbabbe7fe444eb6b))

## [1.59.4](https://github.com/rudderlabs/rudder-server/compare/v1.59.3...v1.59.4) (2025-09-22)


### Bug Fixes

* keydb grpc config ([#6370](https://github.com/rudderlabs/rudder-server/issues/6370)) ([e497ce6](https://github.com/rudderlabs/rudder-server/commit/e497ce6a3da83e188ae9c13b243917fd62528b6a))

## [1.59.3](https://github.com/rudderlabs/rudder-server/compare/v1.59.2...v1.59.3) (2025-09-19)


### Bug Fixes

* naming collision in redis throttling configuration ([#6365](https://github.com/rudderlabs/rudder-server/issues/6365)) ([c8cedd5](https://github.com/rudderlabs/rudder-server/commit/c8cedd5fab633bb5770afda2e98657c2bf0e5988))

## [1.59.2](https://github.com/rudderlabs/rudder-server/compare/v1.59.1...v1.59.2) (2025-09-17)


### Bug Fixes

* missing keydb client stats ([#6360](https://github.com/rudderlabs/rudder-server/issues/6360)) ([5e395ad](https://github.com/rudderlabs/rudder-server/commit/5e395ad48376152f9ba7d7758b98ffd31a860667))

## [1.59.1](https://github.com/rudderlabs/rudder-server/compare/v1.59.0...v1.59.1) (2025-09-17)


### Bug Fixes

* add outgoing metrics to proxy flow ([#6355](https://github.com/rudderlabs/rudder-server/issues/6355)) ([b2e5c8d](https://github.com/rudderlabs/rudder-server/commit/b2e5c8dac7f3a2c8be794094d642841cc62078eb))
* aws session config region ([#6354](https://github.com/rudderlabs/rudder-server/issues/6354)) ([44110a1](https://github.com/rudderlabs/rudder-server/commit/44110a1a8253ad8e9975761f05802510858ce2b8))

## [1.59.0](https://github.com/rudderlabs/rudder-server/compare/v1.58.0...v1.59.0) (2025-09-15)


### Features

* **router:** add request latency and count metrics for router deliveries ([#6288](https://github.com/rudderlabs/rudder-server/issues/6288)) ([c8dd8ef](https://github.com/rudderlabs/rudder-server/commit/c8dd8efd98a41072123b17cdf21e4148ad86542e))


### Bug Fixes

* avoid running migrations for notifier from slaves ([#6303](https://github.com/rudderlabs/rudder-server/issues/6303)) ([761eb46](https://github.com/rudderlabs/rudder-server/commit/761eb463b8de26e7add78c8bf2632b4342b43d8e))
* **batchrouter:** support configurable column ordering in CSVs in sftp ([#6342](https://github.com/rudderlabs/rudder-server/issues/6342)) ([652215b](https://github.com/rudderlabs/rudder-server/commit/652215b2f983e87169f449ec1f39010877330ca1))
* populate table level schemas createdAt updatedAt ([#6344](https://github.com/rudderlabs/rudder-server/issues/6344)) ([a76a509](https://github.com/rudderlabs/rudder-server/commit/a76a5090cb51576bcaa7414de2a868a305ea90f8))
* remove unwanted table level schemas ([#6296](https://github.com/rudderlabs/rudder-server/issues/6296)) ([761eb46](https://github.com/rudderlabs/rudder-server/commit/761eb463b8de26e7add78c8bf2632b4342b43d8e))
* **router:** kinesis rate exceeded errors are being aborted with http 400 ([#6329](https://github.com/rudderlabs/rudder-server/issues/6329)) ([f739d7f](https://github.com/rudderlabs/rudder-server/commit/f739d7fe48d6934db8b425fcb941197a7c093700))
* update ID regex to include underscores in error cleanup ([#6315](https://github.com/rudderlabs/rudder-server/issues/6315)) ([bc1a751](https://github.com/rudderlabs/rudder-server/commit/bc1a751be8f986e9ff7f35bef038579c5e2f4039))


### Miscellaneous

* add logs for events coming with an incorrect source and sourceRunId ([#6309](https://github.com/rudderlabs/rudder-server/issues/6309)) ([17afa60](https://github.com/rudderlabs/rudder-server/commit/17afa605cce039be3e3489f81d549e0527c751b8))
* add readme for OAuth module ([#6335](https://github.com/rudderlabs/rudder-server/issues/6335)) ([3c9f251](https://github.com/rudderlabs/rudder-server/commit/3c9f251ec2508ad0897dcb1553e3d9f619c8c403))
* bump go-kit ([#6321](https://github.com/rudderlabs/rudder-server/issues/6321)) ([87499e0](https://github.com/rudderlabs/rudder-server/commit/87499e04caf0fb7c3935827153ca715f99cd3a4c))
* bump mvdan.cc/gofumpt to v0.9.1 ([#6328](https://github.com/rudderlabs/rudder-server/issues/6328)) ([cf9f653](https://github.com/rudderlabs/rudder-server/commit/cf9f65324f98dc910498a1cebc89b2618a8c299f))
* capture stats for failed transformer client requests ([#6300](https://github.com/rudderlabs/rudder-server/issues/6300)) ([e10d5c1](https://github.com/rudderlabs/rudder-server/commit/e10d5c18c0667f79e7128ad6846e02dba965f9b0))
* clean up legacy MTU logic ([#6314](https://github.com/rudderlabs/rudder-server/issues/6314)) ([a2e753d](https://github.com/rudderlabs/rudder-server/commit/a2e753dd8b84514afa0d61c08b049f4e161fc83d))
* clean up logs to trace double-encoded HLL value issue ([#6310](https://github.com/rudderlabs/rudder-server/issues/6310)) ([c707aea](https://github.com/rudderlabs/rudder-server/commit/c707aea03c0be2dcdd72c7ade0f028b13fc6c861))
* drop unused services/oauth v1 and minor v2 tidy-ups  ([#6275](https://github.com/rudderlabs/rudder-server/issues/6275)) ([c1b84c1](https://github.com/rudderlabs/rudder-server/commit/c1b84c10694226769f1217ce2f77be6139b0eb62))
* improve googlesheets oauth flow and error handling ([#6340](https://github.com/rudderlabs/rudder-server/issues/6340)) ([738d420](https://github.com/rudderlabs/rudder-server/commit/738d4204b2233eee33cfa9db77452154ee76d1f6))
* optimize dtransform payloads and have compaction always enabled ([#6331](https://github.com/rudderlabs/rudder-server/issues/6331)) ([63af856](https://github.com/rudderlabs/rudder-server/commit/63af856b77cf74284b9ba22a57c395ca198371fa))
* remove proc_error jobsdb ([#6287](https://github.com/rudderlabs/rudder-server/issues/6287)) ([5b92665](https://github.com/rudderlabs/rudder-server/commit/5b92665758b20fdf2d18ed623b906012aebf05b5))
* renaming mirroring modes ([#6325](https://github.com/rudderlabs/rudder-server/issues/6325)) ([84687fb](https://github.com/rudderlabs/rudder-server/commit/84687fbabafef62cf57d19dd222602a7f8d93284))
* **router:** ignore throttling costs in pickup throttler ([#6316](https://github.com/rudderlabs/rudder-server/issues/6316)) ([af85b92](https://github.com/rudderlabs/rudder-server/commit/af85b92589e96748b5068442f1b31f342378d1c9))
* sync release v1.58.0 to main branch ([#6294](https://github.com/rudderlabs/rudder-server/issues/6294)) ([565630e](https://github.com/rudderlabs/rudder-server/commit/565630e42d6d164a5771277e7e71eab1eb0938e3))
* unify adaptive and static throttling configuration ([#6327](https://github.com/rudderlabs/rudder-server/issues/6327)) ([077b0fb](https://github.com/rudderlabs/rudder-server/commit/077b0fbfa7c0b5b353d5f1c0ff490d014822204e))
* update rudderlabs/build-scan-push-action to 1.7.0 ([#6320](https://github.com/rudderlabs/rudder-server/issues/6320)) ([edb02d3](https://github.com/rudderlabs/rudder-server/commit/edb02d33a305721d7d0fbebf409384b653a7f460))
* updating keydb client ([#6301](https://github.com/rudderlabs/rudder-server/issues/6301)) ([0f9e3ec](https://github.com/rudderlabs/rudder-server/commit/0f9e3ec0d8b5ea9693986f0c4c8f394da574ef70))

## [1.58.3](https://github.com/rudderlabs/rudder-server/compare/v1.58.2...v1.58.3) (2025-09-15)


### Bug Fixes

* **batchrouter:** support configurable column ordering in CSVs in sftp ([#6342](https://github.com/rudderlabs/rudder-server/issues/6342)) ([1c0cf56](https://github.com/rudderlabs/rudder-server/commit/1c0cf56395a071b588c8d67400acff4bd6eb05fa))

## [1.58.2](https://github.com/rudderlabs/rudder-server/compare/v1.58.1...v1.58.2) (2025-09-11)


### Bug Fixes

* **router:** kinesis rate exceeded errors are being aborted with http 400 ([#6329](https://github.com/rudderlabs/rudder-server/issues/6329)) ([c07565a](https://github.com/rudderlabs/rudder-server/commit/c07565a1bda50e4e252fcae7cdb870c133f76775))

## [1.58.1](https://github.com/rudderlabs/rudder-server/compare/v1.58.0...v1.58.1) (2025-09-04)


### Bug Fixes

* avoid running migrations for notifier from slaves ([#6303](https://github.com/rudderlabs/rudder-server/issues/6303)) ([f698749](https://github.com/rudderlabs/rudder-server/commit/f6987499c8a6fb3a61ebc8c787e4594712770cee))
* remove unwanted table level schemas ([#6296](https://github.com/rudderlabs/rudder-server/issues/6296)) ([1b52d26](https://github.com/rudderlabs/rudder-server/commit/1b52d2698a44286fb32c1b5babb417c34e9966d8))

## [1.58.0](https://github.com/rudderlabs/rudder-server/compare/v1.57.0...v1.58.0) (2025-09-02)


### Features

* implement error normalizer with similarity detection for reporting ([#6248](https://github.com/rudderlabs/rudder-server/issues/6248)) ([b4653d3](https://github.com/rudderlabs/rudder-server/commit/b4653d32c93bd82d6bd826139705dfd1a06e6e15))
* **router:** delivery throttler ([#6225](https://github.com/rudderlabs/rudder-server/issues/6225)) ([f55c7a8](https://github.com/rudderlabs/rudder-server/commit/f55c7a8427dd5609c39294f6215d124c526f8baa))


### Bug Fixes

* cron tracker query causing master restarts ([#6252](https://github.com/rudderlabs/rudder-server/issues/6252)) ([51437b9](https://github.com/rudderlabs/rudder-server/commit/51437b9b8b2e5456684e2b07f2ff96a9f7393f4c))
* snowpipe events getting duplicated if status API fails ([#6211](https://github.com/rudderlabs/rudder-server/issues/6211)) ([#6244](https://github.com/rudderlabs/rudder-server/issues/6244)) ([8d6838d](https://github.com/rudderlabs/rudder-server/commit/8d6838dcb817f5e2465e46bf0c126972edcf13e7))
* transformation metrics count amplification ([#6258](https://github.com/rudderlabs/rudder-server/issues/6258)) ([fded7b3](https://github.com/rudderlabs/rudder-server/commit/fded7b39bc24cf98ed5e87241a2bf34570a61a55))
* update table schema local repository ([#6255](https://github.com/rudderlabs/rudder-server/issues/6255)) ([2ec9a9f](https://github.com/rudderlabs/rudder-server/commit/2ec9a9f78bb8032d7a6c1fed133d05bb7171de3a))
* update table schema local repository ([#6255](https://github.com/rudderlabs/rudder-server/issues/6255)) ([4446e5b](https://github.com/rudderlabs/rudder-server/commit/4446e5b6bd897accc169794349eab853696aab58))
* use getStringifiedSampleEvent for consistent sample event handling ([#6290](https://github.com/rudderlabs/rudder-server/issues/6290)) ([526975c](https://github.com/rudderlabs/rudder-server/commit/526975c56e65b52905aeeeabd5844d9788ecb657))
* use source-id for getting cached schemas ([#6268](https://github.com/rudderlabs/rudder-server/issues/6268)) ([2ec9a9f](https://github.com/rudderlabs/rudder-server/commit/2ec9a9f78bb8032d7a6c1fed133d05bb7171de3a))
* use source-id for getting cached schemas ([#6268](https://github.com/rudderlabs/rudder-server/issues/6268)) ([90e4191](https://github.com/rudderlabs/rudder-server/commit/90e4191b5fb0a336672d664dffc27a87a28304b8))
* warehouse migrations from master only ([#6282](https://github.com/rudderlabs/rudder-server/issues/6282)) ([2309507](https://github.com/rudderlabs/rudder-server/commit/2309507e1debd15b90a07c34d01559176744b1db))


### Miscellaneous

* add alert for stuck snowpipe pipeline ([#6271](https://github.com/rudderlabs/rudder-server/issues/6271)) ([2ec9a9f](https://github.com/rudderlabs/rudder-server/commit/2ec9a9f78bb8032d7a6c1fed133d05bb7171de3a))
* add context information on ut http error logs ([#6278](https://github.com/rudderlabs/rudder-server/issues/6278)) ([424f22c](https://github.com/rudderlabs/rudder-server/commit/424f22c658dea4d73186a81dac5ffe284268b0eb))
* bump amannn/action-semantic-pull-request from 5 to 6 ([#6237](https://github.com/rudderlabs/rudder-server/issues/6237)) ([41c1548](https://github.com/rudderlabs/rudder-server/commit/41c154881adde4130501e9d4f96d50ef7a08856b))
* bump the go-deps group with 15 updates ([#6247](https://github.com/rudderlabs/rudder-server/issues/6247)) ([8d6838d](https://github.com/rudderlabs/rudder-server/commit/8d6838dcb817f5e2465e46bf0c126972edcf13e7))
* bump the go-deps group with 3 updates ([#6254](https://github.com/rudderlabs/rudder-server/issues/6254)) ([02a0263](https://github.com/rudderlabs/rudder-server/commit/02a0263bb29a77423d402370c7fcccac9b7c4bea))
* cleanup for schema snapshoting ([#6257](https://github.com/rudderlabs/rudder-server/issues/6257)) ([4f3a68f](https://github.com/rudderlabs/rudder-server/commit/4f3a68f6499f2789a0b8ed831433c324d5abba5d))
* remove flaky GooglePubSub retry configuration tests ([#6260](https://github.com/rudderlabs/rudder-server/issues/6260)) ([6c48784](https://github.com/rudderlabs/rudder-server/commit/6c48784551c7c18b2dbe16dea1af26fa5a09c376))
* remove null handling of upload id in load files ([#6241](https://github.com/rudderlabs/rudder-server/issues/6241)) ([8d6838d](https://github.com/rudderlabs/rudder-server/commit/8d6838dcb817f5e2465e46bf0c126972edcf13e7))
* remove unused network code ([#6266](https://github.com/rudderlabs/rudder-server/issues/6266)) ([f7cbc94](https://github.com/rudderlabs/rudder-server/commit/f7cbc94b4c3c373a67dd68edb7b85cc4f83b601c))
* **router:** rename endpointLabel to endpointPath ([#6279](https://github.com/rudderlabs/rudder-server/issues/6279)) ([c933525](https://github.com/rudderlabs/rudder-server/commit/c9335258e4b3c8f989447ede9283273df1473b49))

## [1.57.3](https://github.com/rudderlabs/rudder-server/compare/v1.57.2...v1.57.3) (2025-08-25)


### Miscellaneous

* add alert for stuck snowpipe pipeline ([#6271](https://github.com/rudderlabs/rudder-server/issues/6271)) ([a625462](https://github.com/rudderlabs/rudder-server/commit/a625462f7398ee24cef7f2e5af5fcf42b72f429c))

## [1.57.2](https://github.com/rudderlabs/rudder-server/compare/v1.57.1...v1.57.2) (2025-08-22)


### Bug Fixes

* use source-id for getting cached schemas ([#6268](https://github.com/rudderlabs/rudder-server/issues/6268)) ([ea0dab3](https://github.com/rudderlabs/rudder-server/commit/ea0dab3b346c9a79f861b99f971fa4838bcf6a12))

## [1.57.1](https://github.com/rudderlabs/rudder-server/compare/v1.57.0...v1.57.1) (2025-08-20)


### Bug Fixes

* update table schema local repository ([#6255](https://github.com/rudderlabs/rudder-server/issues/6255)) ([ddce7e4](https://github.com/rudderlabs/rudder-server/commit/ddce7e4d929f23a8ae14a3867a90634a51e3332b))

## [1.57.0](https://github.com/rudderlabs/rudder-server/compare/v1.56.0...v1.57.0) (2025-08-19)


### Features

* add support for manual sync mode in warehouse ([#6199](https://github.com/rudderlabs/rudder-server/issues/6199)) ([6f87119](https://github.com/rudderlabs/rudder-server/commit/6f871192505e4c406674e6c26168c5ba101e72ea))
* enable oauthV2 by removing oauthV2enabled variable ([#6175](https://github.com/rudderlabs/rudder-server/issues/6175)) ([caad8f0](https://github.com/rudderlabs/rudder-server/commit/caad8f078cba5f5a4b3acf93a643a2dd793f5b3b))
* **router:** support different throttler per event type ([#6181](https://github.com/rudderlabs/rudder-server/issues/6181)) ([12254bb](https://github.com/rudderlabs/rudder-server/commit/12254bbc2c4d89edadc42725c23721831d408242))
* warehouse grpc API to get namespace mappings of a destination ([#6200](https://github.com/rudderlabs/rudder-server/issues/6200)) ([9613236](https://github.com/rudderlabs/rudder-server/commit/96132368d17d7d571098e3c9401c3f68eb4be403))


### Bug Fixes

* adaptive throttling not applying dynamic throttling limits consistently ([#6219](https://github.com/rudderlabs/rudder-server/issues/6219)) ([478b2e1](https://github.com/rudderlabs/rudder-server/commit/478b2e137f3d712d03b35913e283dd3b7f7b618d))
* error extractor to handle nested JSON responses ([#6209](https://github.com/rudderlabs/rudder-server/issues/6209)) ([ffc0d7a](https://github.com/rudderlabs/rudder-server/commit/ffc0d7a8767a6a15358029f2e80cb8c5b8707099))
* getting occasional unauthenticated errors from googlepubsub ([#6228](https://github.com/rudderlabs/rudder-server/issues/6228)) ([cc39306](https://github.com/rudderlabs/rudder-server/commit/cc39306e97ea474d7e54a11cce61c3c19920e8f8))
* handle snowpipe service restarts in destination polling logic ([#6236](https://github.com/rudderlabs/rudder-server/issues/6236)) ([b76bc7f](https://github.com/rudderlabs/rudder-server/commit/b76bc7f3eb770143821ba0138b3290f12a610f96))
* handling empty schema for table level schemas ([#6233](https://github.com/rudderlabs/rudder-server/issues/6233)) ([cc39306](https://github.com/rudderlabs/rudder-server/commit/cc39306e97ea474d7e54a11cce61c3c19920e8f8))
* histogram buckets for schema snapshots ([#6234](https://github.com/rudderlabs/rudder-server/issues/6234)) ([cc39306](https://github.com/rudderlabs/rudder-server/commit/cc39306e97ea474d7e54a11cce61c3c19920e8f8))
* warehouse source empty jobs ([#6204](https://github.com/rudderlabs/rudder-server/issues/6204)) ([42f5ae4](https://github.com/rudderlabs/rudder-server/commit/42f5ae496fa55597bb730cb92158871b2cf01698))


### Miscellaneous

* bump  the go-dependencies group with 12 updates ([#6189](https://github.com/rudderlabs/rudder-server/issues/6189)) ([e6e2bcd](https://github.com/rudderlabs/rudder-server/commit/e6e2bcd68daf47b5b4eeb26ce30102ea385aa8b6))
* enforcing non-sugared logger ([#6066](https://github.com/rudderlabs/rudder-server/issues/6066)) ([b24ded8](https://github.com/rudderlabs/rudder-server/commit/b24ded86ed9912fd6938876d55c3cce371cb62ba))
* force new MTU metrics from 1st September 2025 onwards ([#6227](https://github.com/rudderlabs/rudder-server/issues/6227)) ([154d2c3](https://github.com/rudderlabs/rudder-server/commit/154d2c3d67aef2d2714ab16f1982ff6f2e05e15b))
* implement configurable deduplication mirror mode ([#6224](https://github.com/rudderlabs/rudder-server/issues/6224)) ([c97ad7a](https://github.com/rudderlabs/rudder-server/commit/c97ad7aa5ce6bbdc682ac77a30d5cba9e1676ce3))
* refactor Google Pub/Sub to add retry logic for auth errors ([#6229](https://github.com/rudderlabs/rudder-server/issues/6229)) ([cc39306](https://github.com/rudderlabs/rudder-server/commit/cc39306e97ea474d7e54a11cce61c3c19920e8f8))
* remove enableV2NotifierJob flag support ([#6196](https://github.com/rudderlabs/rudder-server/issues/6196)) ([8be54bf](https://github.com/rudderlabs/rudder-server/commit/8be54bf928a9be5d194cec5a5bf508d72a825b32))
* remove event blocking flag ([#6240](https://github.com/rudderlabs/rudder-server/issues/6240)) ([e668e14](https://github.com/rudderlabs/rudder-server/commit/e668e1425c12a9b270464e6a229bfcef007a6c10))
* remove queryWithUploadId flag support for load files ([#6192](https://github.com/rudderlabs/rudder-server/issues/6192)) ([e6e2bcd](https://github.com/rudderlabs/rudder-server/commit/e6e2bcd68daf47b5b4eeb26ce30102ea385aa8b6))
* revert "fix: snowpipe events getting duplicated if status API fails" ([#6211](https://github.com/rudderlabs/rudder-server/issues/6211)) ([777b08e](https://github.com/rudderlabs/rudder-server/commit/777b08e58b083535d4fd9261a20d82cf4159514a))
* skip warehouse destinations from version deprecation error extraction ([#6226](https://github.com/rudderlabs/rudder-server/issues/6226)) ([87c3320](https://github.com/rudderlabs/rudder-server/commit/87c3320ea33a12c27efe6a2294ad1f9af4787ad1))
* stop collecting errors in proc_error jobsdb ([#6232](https://github.com/rudderlabs/rudder-server/issues/6232)) ([c600968](https://github.com/rudderlabs/rudder-server/commit/c6009685f1c7dfeae43bd35425a70213012c7786))
* throttler should emit no warning if not enabled ([#6223](https://github.com/rudderlabs/rudder-server/issues/6223)) ([0773168](https://github.com/rudderlabs/rudder-server/commit/07731684d1cfd2bcb12958de9dec4971b68542a7))
* update keydb dependency ([#6222](https://github.com/rudderlabs/rudder-server/issues/6222)) ([d1d64bc](https://github.com/rudderlabs/rudder-server/commit/d1d64bc5fdef4d2f0f5161a6e98960ef2980536a))
* use harbor to pull docker images ([#6210](https://github.com/rudderlabs/rudder-server/issues/6210)) ([6c324cf](https://github.com/rudderlabs/rudder-server/commit/6c324cf633b5e0c21cba716da2a5aedd7dd64a18))

## [1.56.3](https://github.com/rudderlabs/rudder-server/compare/v1.56.2...v1.56.3) (2025-08-14)


### Bug Fixes

* getting occasional unauthenticated errors from googlepubsub ([#6228](https://github.com/rudderlabs/rudder-server/issues/6228)) ([5aaadfb](https://github.com/rudderlabs/rudder-server/commit/5aaadfb1a9cee2cdd02cea7ddd6a02f7e3e324c7))
* handling empty schema for table level schemas ([#6233](https://github.com/rudderlabs/rudder-server/issues/6233)) ([41b531b](https://github.com/rudderlabs/rudder-server/commit/41b531b5cad9a28c3ab4ec9668e1418c91823ee0))
* histogram buckets for schema snapshots ([#6234](https://github.com/rudderlabs/rudder-server/issues/6234)) ([e0aafda](https://github.com/rudderlabs/rudder-server/commit/e0aafdaaa4d50172e3006f157840556d5b137886))


### Miscellaneous

* refactor Google Pub/Sub to add retry logic for auth errors ([#6229](https://github.com/rudderlabs/rudder-server/issues/6229)) ([5bb6589](https://github.com/rudderlabs/rudder-server/commit/5bb6589dfdabb5339054c6166f064008a5cf06c4))

## [1.56.2](https://github.com/rudderlabs/rudder-server/compare/v1.56.1...v1.56.2) (2025-08-04)


### Miscellaneous

* revert "fix: snowpipe events getting duplicated if status API fails" ([#6211](https://github.com/rudderlabs/rudder-server/issues/6211)) ([6005630](https://github.com/rudderlabs/rudder-server/commit/6005630e666a36f15152b88379db43f394b43c4f))

## [1.56.1](https://github.com/rudderlabs/rudder-server/compare/v1.56.0...v1.56.1) (2025-08-01)


### Bug Fixes

* warehouse source empty jobs ([#6204](https://github.com/rudderlabs/rudder-server/issues/6204)) ([e27b8c0](https://github.com/rudderlabs/rudder-server/commit/e27b8c0628f713bd0c7d2bd1597bab1e334102a0))

## [1.56.0](https://github.com/rudderlabs/rudder-server/compare/v1.55.0...v1.56.0) (2025-07-29)


### Features

* change datatype from jsonb to text for warehouse ([#6118](https://github.com/rudderlabs/rudder-server/issues/6118)) ([bf90708](https://github.com/rudderlabs/rudder-server/commit/bf9070877a4d23a27fa5b160134fb4081663a960))
* enable lz4 compression for warehouse ([#6119](https://github.com/rudderlabs/rudder-server/issues/6119)) ([c8afe87](https://github.com/rudderlabs/rudder-server/commit/c8afe873b66557d52a91c0a772cb71c9f29f61a6))
* stats for notifier repo module ([#6184](https://github.com/rudderlabs/rudder-server/issues/6184)) ([44a0e9f](https://github.com/rudderlabs/rudder-server/commit/44a0e9fe9e43f3917ee49739d08b238ccf2efadf))
* stats for warehouse repo module ([#6179](https://github.com/rudderlabs/rudder-server/issues/6179)) ([07c0391](https://github.com/rudderlabs/rudder-server/commit/07c03918d8a4e2b5b74d4ab7c3915ce2755717f2))


### Bug Fixes

* add validation to adjustedConversionTime ([#6092](https://github.com/rudderlabs/rudder-server/issues/6092)) ([e33bbf9](https://github.com/rudderlabs/rudder-server/commit/e33bbf99b04e4ab3323f071a038e7c1d77cdceb8))
* dangling connection start time not being logged properly ([#6157](https://github.com/rudderlabs/rudder-server/issues/6157)) ([965e099](https://github.com/rudderlabs/rudder-server/commit/965e0997552e97f646c342101638b88a7a50c2e8))
* invalidate warehouse schema cache in case of export error ([#6131](https://github.com/rudderlabs/rudder-server/issues/6131)) ([c04a953](https://github.com/rudderlabs/rudder-server/commit/c04a9536b413b54b3496301d15f71e59bff5ce6b))
* load files not being regenerated if schema is outdated ([#6149](https://github.com/rudderlabs/rudder-server/issues/6149)) ([0b26aed](https://github.com/rudderlabs/rudder-server/commit/0b26aed1c2588bf3f43b7379ce72da685a070d21))
* negative MTU count ([#6180](https://github.com/rudderlabs/rudder-server/issues/6180)) ([ecdd64f](https://github.com/rudderlabs/rudder-server/commit/ecdd64f26836cfb949adecbce14eca134a113468))
* overwrite payloadStage in error response for aborted jobs ([#6193](https://github.com/rudderlabs/rudder-server/issues/6193)) ([5d82fa7](https://github.com/rudderlabs/rudder-server/commit/5d82fa726f74770bbf09296d8be6d810f7ed2efa))
* **router:** timeout doesn't reset when there are no jobs ([#6171](https://github.com/rudderlabs/rudder-server/issues/6171)) ([1e66738](https://github.com/rudderlabs/rudder-server/commit/1e667383b2cd39216b6cf43c83eafdd8086b1762))
* **router:** worker's batch timeout is getting resetted after new job arrival ([#6167](https://github.com/rudderlabs/rudder-server/issues/6167)) ([1e66738](https://github.com/rudderlabs/rudder-server/commit/1e667383b2cd39216b6cf43c83eafdd8086b1762))
* schema not being fetched from warehouse for new warehouse destinations ([#6128](https://github.com/rudderlabs/rudder-server/issues/6128)) ([6e13cd4](https://github.com/rudderlabs/rudder-server/commit/6e13cd4cee3bcc53d3e569f094b7e4b3bd4d75ac))
* snowpipe events getting duplicated if status API fails ([#6125](https://github.com/rudderlabs/rudder-server/issues/6125)) ([2c11854](https://github.com/rudderlabs/rudder-server/commit/2c1185440534ab2202482b1b6653d8b1c8e9c9b7))
* update warehouse schema expiry only when fetched from warehouse ([#6130](https://github.com/rudderlabs/rudder-server/issues/6130)) ([e0ded8c](https://github.com/rudderlabs/rudder-server/commit/e0ded8ca19c1d3bb76f23acbf2e65a7743075a49))
* **warehouse:** add mutex to mockStageFilesRepo to prevent data race in tests (WAR-960 ([#6156](https://github.com/rudderlabs/rudder-server/issues/6156)) ([29c6f01](https://github.com/rudderlabs/rudder-server/commit/29c6f01d8414e6b20a7cd2787e33cbf0135743ed))


### Miscellaneous

* bump the go deps group across 1 directory with 12 updates ([#6178](https://github.com/rudderlabs/rudder-server/issues/6178)) ([f57c6e5](https://github.com/rudderlabs/rudder-server/commit/f57c6e5710ea15f17d43f489997b0697f2ac734e))
* clean up processor vars ([#6159](https://github.com/rudderlabs/rudder-server/issues/6159)) ([0dbc721](https://github.com/rudderlabs/rudder-server/commit/0dbc721b7ae3f893597e4b545d43da7c18e3ecf6))
* cleanup aws v1 ([#6113](https://github.com/rudderlabs/rudder-server/issues/6113)) ([be1fb41](https://github.com/rudderlabs/rudder-server/commit/be1fb413d96e54bebaa544d909cb7cc2394d5a66))
* **jobsdb:** introduce context with timeout during add new ds loop ([#6150](https://github.com/rudderlabs/rudder-server/issues/6150)) ([1a151c9](https://github.com/rudderlabs/rudder-server/commit/1a151c9d6018d4248bcc5715e46ab2a4ac2f11b4))
* **jobsdb:** remove foreign key constraint ([#6154](https://github.com/rudderlabs/rudder-server/issues/6154)) ([6de673f](https://github.com/rudderlabs/rudder-server/commit/6de673f691193fa210580aadbe7b0bcde9a3cab5))
* modifications and tests related chagnes for the warehouse lz4 and jsonb to text conversion ([#6185](https://github.com/rudderlabs/rudder-server/issues/6185)) ([a043353](https://github.com/rudderlabs/rudder-server/commit/a043353580b736bf8e7303538bae28fc0f3e4166))
* modifications and tests related changes for the notifier lz4 and jsonb to text conversion ([#6183](https://github.com/rudderlabs/rudder-server/issues/6183)) ([918044b](https://github.com/rudderlabs/rudder-server/commit/918044b83ee5aae00f1dfd8f5966921e9d203be0))
* **router:** separate worker loop batching logic from processing logic ([#6173](https://github.com/rudderlabs/rudder-server/issues/6173)) ([af4703d](https://github.com/rudderlabs/rudder-server/commit/af4703d83691caced4f6ab5a0a3077ed7d566e9f))
* sync release v1.55.0 to main branch ([#6158](https://github.com/rudderlabs/rudder-server/issues/6158)) ([3d2156b](https://github.com/rudderlabs/rudder-server/commit/3d2156bfb2dabf5de92ace978aff25f52f2efa0d))

## [1.55.2](https://github.com/rudderlabs/rudder-server/compare/v1.55.1...v1.55.2) (2025-07-24)


### Bug Fixes

* **router:** timeout doesn't reset when there are no jobs ([#6171](https://github.com/rudderlabs/rudder-server/issues/6171)) ([484bbea](https://github.com/rudderlabs/rudder-server/commit/484bbea85d2ded0a87b8920cef23cc41100ef2af))

## [1.55.1](https://github.com/rudderlabs/rudder-server/compare/v1.55.0...v1.55.1) (2025-07-24)


### Bug Fixes

* **router:** worker's batch timeout is getting resetted after new job arrival ([#6167](https://github.com/rudderlabs/rudder-server/issues/6167)) ([5c7e8d4](https://github.com/rudderlabs/rudder-server/commit/5c7e8d419abd038da0b4326d3e7b74752cb45e30))

## [1.55.0](https://github.com/rudderlabs/rudder-server/compare/v1.53.0...v1.55.0) (2025-07-22)


### Features

* add support for snowpipe destination in rudder-cli ([#6055](https://github.com/rudderlabs/rudder-server/issues/6055)) ([417b2f5](https://github.com/rudderlabs/rudder-server/commit/417b2f5c18ffef571258f135d21b9a5098e9492c))
* handling schema consolidation ([#6101](https://github.com/rudderlabs/rudder-server/issues/6101)) ([59437e6](https://github.com/rudderlabs/rudder-server/commit/59437e63334df6cdb722c0b66d84e634192b3d5d))
* implement configurable event blocking ([#6018](https://github.com/rudderlabs/rudder-server/issues/6018)) ([0901e5f](https://github.com/rudderlabs/rudder-server/commit/0901e5f0d6f65d6ca31e179d859b664b9e9a41bd))
* implement leaky uploader for invalid payloads ([#6072](https://github.com/rudderlabs/rudder-server/issues/6072)) ([d17efc1](https://github.com/rudderlabs/rudder-server/commit/d17efc11e81181e7b10d5d3d93085adc7d296d0f))
* propagate snowpipe iceberg config to snowpipe service ([#6013](https://github.com/rudderlabs/rudder-server/issues/6013)) ([0901e5f](https://github.com/rudderlabs/rudder-server/commit/0901e5f0d6f65d6ca31e179d859b664b9e9a41bd))
* **router:** support TRANSFORMER_PROXY_URL for dedicated transformer proxy ([#6110](https://github.com/rudderlabs/rudder-server/issues/6110)) ([eff32e6](https://github.com/rudderlabs/rudder-server/commit/eff32e672b0ff48ff0657bfde72ef82937687869))
* segmented storage ([#6117](https://github.com/rudderlabs/rudder-server/issues/6117)) ([45269f4](https://github.com/rudderlabs/rudder-server/commit/45269f4124ed5c5f8b8b7748e4f133c5ce18afc9))
* staging files schema snapshot cached repository with different strategies ([#6099](https://github.com/rudderlabs/rudder-server/issues/6099)) ([943d112](https://github.com/rudderlabs/rudder-server/commit/943d11266de1329380356d826677b1b4866eb92b))
* start populating snapshot id and schema patch ([#6100](https://github.com/rudderlabs/rudder-server/issues/6100)) ([3873cb5](https://github.com/rudderlabs/rudder-server/commit/3873cb5579dc7199d384dd5b319788b98a025d7f))
* **warehouse:** add schema snapshots table and link to staging files (WAR-866) ([#6095](https://github.com/rudderlabs/rudder-server/issues/6095)) ([d6a5ea7](https://github.com/rudderlabs/rudder-server/commit/d6a5ea741c85ada6d7386b86f93a2b58c57de285))


### Bug Fixes

* avoid cleanup object storage for datalakes ([#6133](https://github.com/rudderlabs/rudder-server/issues/6133)) ([3143f04](https://github.com/rudderlabs/rudder-server/commit/3143f04e4af5b2a9931abb31ff0e3e030d42ffd6))
* bigquery load errors population ([#6065](https://github.com/rudderlabs/rudder-server/issues/6065)) ([75085f2](https://github.com/rudderlabs/rudder-server/commit/75085f2abdc77a0f6bfc328e545b3b7d0888f4c6))
* custom type in payload during enrichment ([#6064](https://github.com/rudderlabs/rudder-server/issues/6064)) ([75085f2](https://github.com/rudderlabs/rudder-server/commit/75085f2abdc77a0f6bfc328e545b3b7d0888f4c6))
* disable column index for parquet writer ([#6088](https://github.com/rudderlabs/rudder-server/issues/6088)) ([29f93ce](https://github.com/rudderlabs/rudder-server/commit/29f93ce6c7a89b71d184e635a29c267fed06c634))
* disable column index for parquet writer ([#6088](https://github.com/rudderlabs/rudder-server/issues/6088)) ([0b5b169](https://github.com/rudderlabs/rudder-server/commit/0b5b1697e090c4ab6ab324fe2e081c646ac1c35b))
* disable column index for parquet writer ([#6088](https://github.com/rudderlabs/rudder-server/issues/6088)) ([a8f5adb](https://github.com/rudderlabs/rudder-server/commit/a8f5adbc53ac57abe2ae6103963a78a1cd7d4dc5))
* disable column index for parquet writer ([#6088](https://github.com/rudderlabs/rudder-server/issues/6088)) ([71eee56](https://github.com/rudderlabs/rudder-server/commit/71eee561c4d31fc684d79401023a52ef4b10a1c0))
* duplicate load files for datalakes ([#6037](https://github.com/rudderlabs/rudder-server/issues/6037)) ([c19d8d9](https://github.com/rudderlabs/rudder-server/commit/c19d8d93a88463c9582ff2b3a5b8d32bf976ddaa))
* empty bucket with use rudder storage ([#6145](https://github.com/rudderlabs/rudder-server/issues/6145)) ([e2b8563](https://github.com/rudderlabs/rudder-server/commit/e2b85633baac8b23dd17eb7340e0839f1824146c))
* ensure hasDynamicConfig field always present in DestinationT JSON ([#6057](https://github.com/rudderlabs/rudder-server/issues/6057)) ([7a1c1d6](https://github.com/rudderlabs/rudder-server/commit/7a1c1d60717f0d8407bedb393260eb99cdc01739))
* personalise aws v2 implementation fails with unmarshal error ([#6050](https://github.com/rudderlabs/rudder-server/issues/6050)) ([7a1c1d6](https://github.com/rudderlabs/rudder-server/commit/7a1c1d60717f0d8407bedb393260eb99cdc01739))
* remove region from provider config for backups ([#6109](https://github.com/rudderlabs/rudder-server/issues/6109)) ([29f93ce](https://github.com/rudderlabs/rudder-server/commit/29f93ce6c7a89b71d184e635a29c267fed06c634))
* remove region from provider config for backups ([#6109](https://github.com/rudderlabs/rudder-server/issues/6109)) ([0b5b169](https://github.com/rudderlabs/rudder-server/commit/0b5b1697e090c4ab6ab324fe2e081c646ac1c35b))
* set payloadStage based on reportJobsdbPayload flag ([#6107](https://github.com/rudderlabs/rudder-server/issues/6107)) ([f642bed](https://github.com/rudderlabs/rudder-server/commit/f642bed395958c8c54bff4996f63b6afad8f7f0e))
* statsExcludedTags causes server to shutdown immediately ([#6060](https://github.com/rudderlabs/rudder-server/issues/6060)) ([7a1c1d6](https://github.com/rudderlabs/rudder-server/commit/7a1c1d60717f0d8407bedb393260eb99cdc01739))
* update validation and conversion of timestamp to bingads offline conversion supported format ([#6082](https://github.com/rudderlabs/rudder-server/issues/6082)) ([29f93ce](https://github.com/rudderlabs/rudder-server/commit/29f93ce6c7a89b71d184e635a29c267fed06c634))
* update validation and conversion of timestamp to bingads offline conversion supported format ([#6082](https://github.com/rudderlabs/rudder-server/issues/6082)) ([0b5b169](https://github.com/rudderlabs/rudder-server/commit/0b5b1697e090c4ab6ab324fe2e081c646ac1c35b))
* update validation and conversion of timestamp to bingads offline conversion supported format ([#6082](https://github.com/rudderlabs/rudder-server/issues/6082)) ([a8f5adb](https://github.com/rudderlabs/rudder-server/commit/a8f5adbc53ac57abe2ae6103963a78a1cd7d4dc5))
* update validation and conversion of timestamp to bingads offline conversion supported format ([#6082](https://github.com/rudderlabs/rudder-server/issues/6082)) ([abdb9fc](https://github.com/rudderlabs/rudder-server/commit/abdb9fc1ca5fb442be125af977e9540fee68abff))


### Miscellaneous

* add cursor rules for warehouse ([#6086](https://github.com/rudderlabs/rudder-server/issues/6086)) ([b8b46fa](https://github.com/rudderlabs/rudder-server/commit/b8b46fae3195f2c53536fd9c638d787dd8f914e2))
* add logging for HasDynamicConfig flag in destination config ([#6054](https://github.com/rudderlabs/rudder-server/issues/6054)) ([7a1c1d6](https://github.com/rudderlabs/rudder-server/commit/7a1c1d60717f0d8407bedb393260eb99cdc01739))
* add logging to trace double-encoded HLL value issue ([#6044](https://github.com/rudderlabs/rudder-server/issues/6044)) ([4bddb5d](https://github.com/rudderlabs/rudder-server/commit/4bddb5d5fc840b1f11bf756337cb6d2bee29ab9a))
* add server instance id in warehouse staging file metadata ([#6076](https://github.com/rudderlabs/rudder-server/issues/6076)) ([6fff7e1](https://github.com/rudderlabs/rudder-server/commit/6fff7e19ef43375e480e6887f065d9b7363b8741))
* add tests for bot and blocked events dropped in processor ([#6079](https://github.com/rudderlabs/rudder-server/issues/6079)) ([d85d53d](https://github.com/rudderlabs/rudder-server/commit/d85d53dfcf43a506f440a76d703ddeaffad5d225))
* bump the go-deps group across 1 directory with 19 updates ([#6140](https://github.com/rudderlabs/rudder-server/issues/6140)) ([dfb37d4](https://github.com/rudderlabs/rudder-server/commit/dfb37d41ac3c531c6f48beec2c36aa14e7f17ae4))
* change refresh time log to info ([#6073](https://github.com/rudderlabs/rudder-server/issues/6073)) ([b29b472](https://github.com/rudderlabs/rudder-server/commit/b29b472aa23ca72afd157c86524c676bd973ab13))
* change release to 1.55.0 ([#6152](https://github.com/rudderlabs/rudder-server/issues/6152)) ([4ab9c3b](https://github.com/rudderlabs/rudder-server/commit/4ab9c3b5e500f61bca8f3a94e49737ed0ee31268))
* clean up savePayloadOnError config ([#6104](https://github.com/rudderlabs/rudder-server/issues/6104)) ([7264c0b](https://github.com/rudderlabs/rudder-server/commit/7264c0bcd1adcfd1dc02f232850c74e14403f543))
* drop bot events in processor after capturing metrics ([#6052](https://github.com/rudderlabs/rudder-server/issues/6052)) ([5e2efc5](https://github.com/rudderlabs/rudder-server/commit/5e2efc53e879a867e621fbf719cbda10ddfbc861))
* emit reporting metrics for event dropped due to event blocking ([#6087](https://github.com/rudderlabs/rudder-server/issues/6087)) ([40c1930](https://github.com/rudderlabs/rudder-server/commit/40c1930a01c9d2b320314785d958155314807e11))
* enhance rsources stats collector with component tagging and error handling ([#6124](https://github.com/rudderlabs/rudder-server/issues/6124)) ([29f93ce](https://github.com/rudderlabs/rudder-server/commit/29f93ce6c7a89b71d184e635a29c267fed06c634))
* generate temp creds in v2 for databricks ([#6136](https://github.com/rudderlabs/rudder-server/issues/6136)) ([0d09c37](https://github.com/rudderlabs/rudder-server/commit/0d09c37fa606db51a0fc6cba99dd1b951213bd4c))
* inject stats in source transformer ([#6047](https://github.com/rudderlabs/rudder-server/issues/6047)) ([4998beb](https://github.com/rudderlabs/rudder-server/commit/4998beb25e3016c1bc1f3c38eef07d7ec65ba042))
* keydb deduplication mirroring ([#6058](https://github.com/rudderlabs/rudder-server/issues/6058)) ([7a1c1d6](https://github.com/rudderlabs/rudder-server/commit/7a1c1d60717f0d8407bedb393260eb99cdc01739))
* oauth platform error logs ([#6053](https://github.com/rudderlabs/rudder-server/issues/6053)) ([7a1c1d6](https://github.com/rudderlabs/rudder-server/commit/7a1c1d60717f0d8407bedb393260eb99cdc01739))
* postgres docker load test ([#6061](https://github.com/rudderlabs/rudder-server/issues/6061)) ([a7b4ceb](https://github.com/rudderlabs/rudder-server/commit/a7b4ceb6ab573ef58db869daac249417059d3450))
* reset timer to optimise router batching ([#6114](https://github.com/rudderlabs/rudder-server/issues/6114)) ([f9db3c5](https://github.com/rudderlabs/rudder-server/commit/f9db3c5e83655141c08ea2473ea0c2c1d42ce44b))
* **router:** rename TRANSFORMER_PROXY_URL to DELIVERY_TRANSFORMER_URL for transformer proxy ([#6120](https://github.com/rudderlabs/rudder-server/issues/6120)) ([81dbec0](https://github.com/rudderlabs/rudder-server/commit/81dbec0f369b44d3eb5f70120ae5f7db85502de9))
* sync release v1.54.0 to main branch ([#6078](https://github.com/rudderlabs/rudder-server/issues/6078)) ([9fdb24e](https://github.com/rudderlabs/rudder-server/commit/9fdb24e4c556a0ce1dbd81ee00b48fbeaecf46cc))
* update config key for dedup window in KeyDB ([#6135](https://github.com/rudderlabs/rudder-server/issues/6135)) ([867dc8b](https://github.com/rudderlabs/rudder-server/commit/867dc8be340109bfddb5b563819bb3203483200f))
* update golang.org/x/sync to v0.16.0 ([#6111](https://github.com/rudderlabs/rudder-server/issues/6111)) ([29f93ce](https://github.com/rudderlabs/rudder-server/commit/29f93ce6c7a89b71d184e635a29c267fed06c634))
* update golang.org/x/sync to v0.16.0 ([#6111](https://github.com/rudderlabs/rudder-server/issues/6111)) ([0b5b169](https://github.com/rudderlabs/rudder-server/commit/0b5b1697e090c4ab6ab324fe2e081c646ac1c35b))
* upgrade go kit ([#6103](https://github.com/rudderlabs/rudder-server/issues/6103)) ([29f93ce](https://github.com/rudderlabs/rudder-server/commit/29f93ce6c7a89b71d184e635a29c267fed06c634))
* upgrade go kit ([#6103](https://github.com/rudderlabs/rudder-server/issues/6103)) ([0b5b169](https://github.com/rudderlabs/rudder-server/commit/0b5b1697e090c4ab6ab324fe2e081c646ac1c35b))
* upgrade go kit ([#6103](https://github.com/rudderlabs/rudder-server/issues/6103)) ([a8f5adb](https://github.com/rudderlabs/rudder-server/commit/a8f5adbc53ac57abe2ae6103963a78a1cd7d4dc5))
* use errgroup.Group instead of kitsync.ErrGroup ([#6146](https://github.com/rudderlabs/rudder-server/issues/6146)) ([90bf121](https://github.com/rudderlabs/rudder-server/commit/90bf1215d6b4c08509873808af6d923008985d1a))

## [1.54.6](https://github.com/rudderlabs/rudder-server/compare/v1.54.5...v1.54.6) (2025-07-18)


### Bug Fixes

* avoid cleanup object storage for datalakes ([#6133](https://github.com/rudderlabs/rudder-server/issues/6133)) ([faaab0e](https://github.com/rudderlabs/rudder-server/commit/faaab0e001b9808b4801ecf9096a007069aaf162))

## [1.54.5](https://github.com/rudderlabs/rudder-server/compare/v1.54.4...v1.54.5) (2025-07-17)


### Miscellaneous

* enhance rsources stats collector with component tagging and error handling ([#6124](https://github.com/rudderlabs/rudder-server/issues/6124)) ([3f01505](https://github.com/rudderlabs/rudder-server/commit/3f0150510a83a2b6d721729a402a07ad550235bd))

## [1.54.4](https://github.com/rudderlabs/rudder-server/compare/v1.54.3...v1.54.4) (2025-07-15)


### Bug Fixes

* remove region from provider config for backups ([#6109](https://github.com/rudderlabs/rudder-server/issues/6109)) ([958b586](https://github.com/rudderlabs/rudder-server/commit/958b5868dbe4dcc2d6c4a2dd2dd404698078abb2))


### Miscellaneous

* update golang.org/x/sync to v0.16.0 ([#6111](https://github.com/rudderlabs/rudder-server/issues/6111)) ([d869729](https://github.com/rudderlabs/rudder-server/commit/d86972905799ed426da8bd9d1c271ff745ba4e89))

## [1.54.3](https://github.com/rudderlabs/rudder-server/compare/v1.54.2...v1.54.3) (2025-07-14)


### Miscellaneous

* upgrade go kit ([#6103](https://github.com/rudderlabs/rudder-server/issues/6103)) ([4f1e8d9](https://github.com/rudderlabs/rudder-server/commit/4f1e8d9bb78207d1c89bcbd7dab133905005c863))

## [1.54.2](https://github.com/rudderlabs/rudder-server/compare/v1.54.1...v1.54.2) (2025-07-07)


### Bug Fixes

* disable column index for parquet writer ([#6088](https://github.com/rudderlabs/rudder-server/issues/6088)) ([2b7583e](https://github.com/rudderlabs/rudder-server/commit/2b7583e4830c4746e3be1d7c4f931256d8a661b4))

## [1.54.1](https://github.com/rudderlabs/rudder-server/compare/v1.54.0...v1.54.1) (2025-07-04)


### Bug Fixes

* update validation and conversion of timestamp to bingads offline conversion supported format ([#6082](https://github.com/rudderlabs/rudder-server/issues/6082)) ([07445ed](https://github.com/rudderlabs/rudder-server/commit/07445edb8804810a4ec07a43f6a2d29b1353fce0))

## [1.54.0](https://github.com/rudderlabs/rudder-server/compare/v1.53.0...v1.54.0) (2025-07-02)


### Features

* implement configurable event blocking ([#6018](https://github.com/rudderlabs/rudder-server/issues/6018)) ([0901e5f](https://github.com/rudderlabs/rudder-server/commit/0901e5f0d6f65d6ca31e179d859b664b9e9a41bd))
* implement leaky uploader for invalid payloads ([#6072](https://github.com/rudderlabs/rudder-server/issues/6072)) ([d17efc1](https://github.com/rudderlabs/rudder-server/commit/d17efc11e81181e7b10d5d3d93085adc7d296d0f))
* propagate snowpipe iceberg config to snowpipe service ([#6013](https://github.com/rudderlabs/rudder-server/issues/6013)) ([0901e5f](https://github.com/rudderlabs/rudder-server/commit/0901e5f0d6f65d6ca31e179d859b664b9e9a41bd))


### Bug Fixes

* bigquery load errors population ([#6065](https://github.com/rudderlabs/rudder-server/issues/6065)) ([75085f2](https://github.com/rudderlabs/rudder-server/commit/75085f2abdc77a0f6bfc328e545b3b7d0888f4c6))
* custom type in payload during enrichment ([#6064](https://github.com/rudderlabs/rudder-server/issues/6064)) ([75085f2](https://github.com/rudderlabs/rudder-server/commit/75085f2abdc77a0f6bfc328e545b3b7d0888f4c6))
* ensure hasDynamicConfig field always present in DestinationT JSON ([#6057](https://github.com/rudderlabs/rudder-server/issues/6057)) ([7a1c1d6](https://github.com/rudderlabs/rudder-server/commit/7a1c1d60717f0d8407bedb393260eb99cdc01739))
* personalise aws v2 implementation fails with unmarshal error ([#6050](https://github.com/rudderlabs/rudder-server/issues/6050)) ([7a1c1d6](https://github.com/rudderlabs/rudder-server/commit/7a1c1d60717f0d8407bedb393260eb99cdc01739))
* statsExcludedTags causes server to shutdown immediately ([#6060](https://github.com/rudderlabs/rudder-server/issues/6060)) ([7a1c1d6](https://github.com/rudderlabs/rudder-server/commit/7a1c1d60717f0d8407bedb393260eb99cdc01739))


### Miscellaneous

* add logging for HasDynamicConfig flag in destination config ([#6054](https://github.com/rudderlabs/rudder-server/issues/6054)) ([7a1c1d6](https://github.com/rudderlabs/rudder-server/commit/7a1c1d60717f0d8407bedb393260eb99cdc01739))
* add logging to trace double-encoded HLL value issue ([#6044](https://github.com/rudderlabs/rudder-server/issues/6044)) ([4bddb5d](https://github.com/rudderlabs/rudder-server/commit/4bddb5d5fc840b1f11bf756337cb6d2bee29ab9a))
* drop bot events in processor after capturing metrics ([#6052](https://github.com/rudderlabs/rudder-server/issues/6052)) ([5e2efc5](https://github.com/rudderlabs/rudder-server/commit/5e2efc53e879a867e621fbf719cbda10ddfbc861))
* inject stats in source transformer ([#6047](https://github.com/rudderlabs/rudder-server/issues/6047)) ([4998beb](https://github.com/rudderlabs/rudder-server/commit/4998beb25e3016c1bc1f3c38eef07d7ec65ba042))
* keydb deduplication mirroring ([#6058](https://github.com/rudderlabs/rudder-server/issues/6058)) ([7a1c1d6](https://github.com/rudderlabs/rudder-server/commit/7a1c1d60717f0d8407bedb393260eb99cdc01739))
* oauth platform error logs ([#6053](https://github.com/rudderlabs/rudder-server/issues/6053)) ([7a1c1d6](https://github.com/rudderlabs/rudder-server/commit/7a1c1d60717f0d8407bedb393260eb99cdc01739))
* postgres docker load test ([#6061](https://github.com/rudderlabs/rudder-server/issues/6061)) ([a7b4ceb](https://github.com/rudderlabs/rudder-server/commit/a7b4ceb6ab573ef58db869daac249417059d3450))

## [1.53.2](https://github.com/rudderlabs/rudder-server/compare/v1.53.1...v1.53.2) (2025-06-30)


### Bug Fixes

* bigquery load errors population ([#6065](https://github.com/rudderlabs/rudder-server/issues/6065)) ([0e3e4ab](https://github.com/rudderlabs/rudder-server/commit/0e3e4ab6d1944e3f2f027d2455a6293b52f51e4c))
* custom type in payload during enrichment ([#6064](https://github.com/rudderlabs/rudder-server/issues/6064)) ([fdcd09f](https://github.com/rudderlabs/rudder-server/commit/fdcd09fd9a49f515ebb65a7f4751cb4c1602ed45))

## [1.53.1](https://github.com/rudderlabs/rudder-server/compare/v1.53.0...v1.53.1) (2025-06-26)


### Bug Fixes

* ensure hasDynamicConfig field always present in DestinationT JSON ([#6057](https://github.com/rudderlabs/rudder-server/issues/6057)) ([e328ffb](https://github.com/rudderlabs/rudder-server/commit/e328ffb37dbd352be5404e21858744bd6b20c0a1))
* personalise aws v2 implementation fails with unmarshal error ([#6050](https://github.com/rudderlabs/rudder-server/issues/6050)) ([7b1d80d](https://github.com/rudderlabs/rudder-server/commit/7b1d80d545a75b443e8954624209ba80d01a43df))
* statsExcludedTags causes server to shutdown immediately ([#6060](https://github.com/rudderlabs/rudder-server/issues/6060)) ([6eee5d2](https://github.com/rudderlabs/rudder-server/commit/6eee5d260c71f2e68c37c4e1ebe1957e6d9efdd7))


### Miscellaneous

* add logging for HasDynamicConfig flag in destination config ([#6054](https://github.com/rudderlabs/rudder-server/issues/6054)) ([985d7b2](https://github.com/rudderlabs/rudder-server/commit/985d7b26c3095114ceaa6811cda946d65daed1d5))
* keydb deduplication mirroring ([#6058](https://github.com/rudderlabs/rudder-server/issues/6058)) ([c6e415d](https://github.com/rudderlabs/rudder-server/commit/c6e415d36f532e2d30a3ac512c0b71a71a0f78e3))
* oauth platform error logs ([#6053](https://github.com/rudderlabs/rudder-server/issues/6053)) ([63203a2](https://github.com/rudderlabs/rudder-server/commit/63203a2c5c1de726bdff06960a08cf7b39d41a89))

## [1.53.0](https://github.com/rudderlabs/rudder-server/compare/v1.52.0...v1.53.0) (2025-06-23)


### Features

* add support for Snowflake Iceberg tables ([#5922](https://github.com/rudderlabs/rudder-server/issues/5922)) ([93b3f5e](https://github.com/rudderlabs/rudder-server/commit/93b3f5edffc856e2b174754a27978e2b09107a14))


### Bug Fixes

* add golang.org/x/net/html vulnerability ([#5988](https://github.com/rudderlabs/rudder-server/issues/5988)) ([92f8c1c](https://github.com/rudderlabs/rudder-server/commit/92f8c1c494a9b2dcab0b68beace460eb35f71ee8))
* add source type to internalBatch request stats ([#6030](https://github.com/rudderlabs/rudder-server/issues/6030)) ([1c8350e](https://github.com/rudderlabs/rudder-server/commit/1c8350e077ef7f41f0038fb40a5963b96a011086))
* add validation to skip disabled destinations to be associated with accounts ([#5985](https://github.com/rudderlabs/rudder-server/issues/5985)) ([06a584c](https://github.com/rudderlabs/rudder-server/commit/06a584c78d7926b051478728f315f15d77565904))
* signal handling in NotifyContextWithCallback ([#5987](https://github.com/rudderlabs/rudder-server/issues/5987)) ([c3fc223](https://github.com/rudderlabs/rudder-server/commit/c3fc22365e31e1724e4271030f06907f7e90e71a))


### Miscellaneous

* add metrics for duplicate events in staging files ([#5998](https://github.com/rudderlabs/rudder-server/issues/5998)) ([2e3ffc5](https://github.com/rudderlabs/rudder-server/commit/2e3ffc55df4d3d1e88a4e89b5029e2e8f8f023db))
* bump go kit ([#6034](https://github.com/rudderlabs/rudder-server/issues/6034)) ([1fcb140](https://github.com/rudderlabs/rudder-server/commit/1fcb1402f3ebb63cc2df1bc0482a9c120dd7c2f9))
* create enterprise images with an additional race enabled build ([#5999](https://github.com/rudderlabs/rudder-server/issues/5999)) ([f8d2a94](https://github.com/rudderlabs/rudder-server/commit/f8d2a94a811ef925eea68facf832863963211716))
* enable warehouse race test ([#5997](https://github.com/rudderlabs/rudder-server/issues/5997)) ([baa83f7](https://github.com/rudderlabs/rudder-server/commit/baa83f7d0c32c2e0e1d122f0571f6adb40e70d47))
* gateway warehouse integration test ([#5996](https://github.com/rudderlabs/rudder-server/issues/5996)) ([861fada](https://github.com/rudderlabs/rudder-server/commit/861fadab1a9dca2c83348f2560f6a4366d99a0c2))
* sync release v1.52.1 to main branch ([#6009](https://github.com/rudderlabs/rudder-server/issues/6009)) ([deb8c00](https://github.com/rudderlabs/rudder-server/commit/deb8c0060d35e5113bb08e9169805e36c9b797e2))
* sync release v1.52.2 to main branch ([#6019](https://github.com/rudderlabs/rudder-server/issues/6019)) ([6cdbb65](https://github.com/rudderlabs/rudder-server/commit/6cdbb652e564a85d59de03033a0e05bdaa2736e8))
* sync release v1.52.3 to main branch ([#6024](https://github.com/rudderlabs/rudder-server/issues/6024)) ([3fecf81](https://github.com/rudderlabs/rudder-server/commit/3fecf81a5e342dce6370f1742f52d544bb8b6c1b))
* sync release v1.52.4 to main branch ([#6027](https://github.com/rudderlabs/rudder-server/issues/6027)) ([fbf54fe](https://github.com/rudderlabs/rudder-server/commit/fbf54fe478767ff336ec4c2cfb7e3dfbc24ed526))
* sync release v1.52.5 to main branch ([#6032](https://github.com/rudderlabs/rudder-server/issues/6032)) ([8f60155](https://github.com/rudderlabs/rudder-server/commit/8f60155ca5fdff65269d3ed11e8369f8dfb2c36f))
* update nodeSelector for warehouse benchmark deploy ([#6001](https://github.com/rudderlabs/rudder-server/issues/6001)) ([4e6d4ac](https://github.com/rudderlabs/rudder-server/commit/4e6d4ac5f4da49946925fc63e3c5ade093f9faa4))
* use a reloadable config for deciding whether to shudown on non-reloadable config change ([#6036](https://github.com/rudderlabs/rudder-server/issues/6036)) ([3d0a05a](https://github.com/rudderlabs/rudder-server/commit/3d0a05a22ce8d1326b2074f11f713724f86214e4))
* use kitsync.ErrGroup instead of errgroup.Group ([#6011](https://github.com/rudderlabs/rudder-server/issues/6011)) ([bba66d6](https://github.com/rudderlabs/rudder-server/commit/bba66d64b14f4333ac43534827770e8262e7cf0d))

## [1.52.5](https://github.com/rudderlabs/rudder-server/compare/v1.52.4...v1.52.5) (2025-06-20)


### Bug Fixes

* warehouse transformations id resolution ([#6029](https://github.com/rudderlabs/rudder-server/issues/6029)) ([72ef429](https://github.com/rudderlabs/rudder-server/commit/72ef4290a57b20a7a53431091a7adea603b1e187))

## [1.52.4](https://github.com/rudderlabs/rudder-server/compare/v1.52.3...v1.52.4) (2025-06-20)


### Miscellaneous

* additional stats for schema sizes ([#6020](https://github.com/rudderlabs/rudder-server/issues/6020)) ([09091c7](https://github.com/rudderlabs/rudder-server/commit/09091c7507d82321b4ef489305cd33176645c533))
* warehouse transformations parsing timestamp and serialisation ([#6025](https://github.com/rudderlabs/rudder-server/issues/6025)) ([e379398](https://github.com/rudderlabs/rudder-server/commit/e379398d68d52d5490801279cfd8eabc15c7b8cd))

## [1.52.3](https://github.com/rudderlabs/rudder-server/compare/v1.52.2...v1.52.3) (2025-06-19)


### Miscellaneous

* add logs oauthv2 and cdm ([#6022](https://github.com/rudderlabs/rudder-server/issues/6022)) ([c999627](https://github.com/rudderlabs/rudder-server/commit/c999627c0c56462671e68af7af4ee1f2326c560c))

## [1.52.2](https://github.com/rudderlabs/rudder-server/compare/v1.52.1...v1.52.2) (2025-06-18)


### Bug Fixes

* incorrect snowpipe channel id being returned if insert recreates the channel ([#6012](https://github.com/rudderlabs/rudder-server/issues/6012)) ([71cbabe](https://github.com/rudderlabs/rudder-server/commit/71cbabefd6e03173d0f4485d97ab4c2927fee2e8))

## [1.52.1](https://github.com/rudderlabs/rudder-server/compare/v1.52.0...v1.52.1) (2025-06-17)


### Miscellaneous

* downgrade golang.org/x/sync to v0.13.0 ([#6006](https://github.com/rudderlabs/rudder-server/issues/6006)) ([2af9641](https://github.com/rudderlabs/rudder-server/commit/2af9641c466bc6947944f729e75c66cbc6787389))
* **processor:** use pipeline-specific destination locks during store ([#5992](https://github.com/rudderlabs/rudder-server/issues/5992)) ([f5b8cf7](https://github.com/rudderlabs/rudder-server/commit/f5b8cf7d43098d2690aef2851409203e2ea9dba3))

## [1.52.0](https://github.com/rudderlabs/rudder-server/compare/v1.51.0...v1.52.0) (2025-06-16)


### Features

* capture bot metrics post deduplication ([#5956](https://github.com/rudderlabs/rudder-server/issues/5956)) ([94f40c8](https://github.com/rudderlabs/rudder-server/commit/94f40c8e2f59f1eefa128ee6b39738dcee095a90))
* detect and handle memory-fenced responses in rudder-server ([#5935](https://github.com/rudderlabs/rudder-server/issues/5935)) ([af45808](https://github.com/rudderlabs/rudder-server/commit/af45808bd66ffc813230249b4b1c3dda7cde2834))
* migrate cloud destinations to v2 sdk ([#5916](https://github.com/rudderlabs/rudder-server/issues/5916)) ([93d64f5](https://github.com/rudderlabs/rudder-server/commit/93d64f532c4582266f95dcba8a7562109d5bb92b))
* shutdown server on non-reloadable config change ([#5941](https://github.com/rudderlabs/rudder-server/issues/5941)) ([985d3f9](https://github.com/rudderlabs/rudder-server/commit/985d3f911b2ddbbf837ff03286248019a1f222d2))


### Bug Fixes

* duplicates in snowpipe streaming due to stale channel cache ([#5957](https://github.com/rudderlabs/rudder-server/issues/5957)) ([4badd49](https://github.com/rudderlabs/rudder-server/commit/4badd49d0429e58d31555221ce62657a6d789d30))
* gcs file deletion timing out ([#5951](https://github.com/rudderlabs/rudder-server/issues/5951)) ([e4abe53](https://github.com/rudderlabs/rudder-server/commit/e4abe53a4fe6b4dadb5adb9769f0c6d16b0f97ba))
* update and extend async event delivery time metrics tests for JobParameters logic ([#5975](https://github.com/rudderlabs/rudder-server/issues/5975)) ([01483d5](https://github.com/rudderlabs/rudder-server/commit/01483d5eac9221509db1e78efeaa9cae9d61eee0))
* warehouse transformations deep copying arguments ([#5979](https://github.com/rudderlabs/rudder-server/issues/5979)) ([28d15ac](https://github.com/rudderlabs/rudder-server/commit/28d15ac2549dac724fa81c8c329e60ce85a7a22a))


### Miscellaneous

* add conversionTime iso 8601 validation for bingads oc ([#5858](https://github.com/rudderlabs/rudder-server/issues/5858)) ([3e0dc6f](https://github.com/rudderlabs/rudder-server/commit/3e0dc6faf94d3fda2778e162ebebb71aa8e90ae6))
* create new backoff on every reporting request ([#5993](https://github.com/rudderlabs/rudder-server/issues/5993)) ([7e3715a](https://github.com/rudderlabs/rudder-server/commit/7e3715af9f6c872ab0e9bb2175addda94ef82413))
* **deps:** bump the go-deps group across 1 directory with 21 updates ([#5983](https://github.com/rudderlabs/rudder-server/issues/5983)) ([aa3ee66](https://github.com/rudderlabs/rudder-server/commit/aa3ee669f50c82031742c96e0aa392e825e4abe1))
* remove golang.org/x/crypto v0.32.0 ([#5986](https://github.com/rudderlabs/rudder-server/issues/5986)) ([6fbb5a3](https://github.com/rudderlabs/rudder-server/commit/6fbb5a339e51d7c461b0647afb974ff121c25b37))
* sync release v1.51.0 to main branch ([#5971](https://github.com/rudderlabs/rudder-server/issues/5971)) ([b9b1a21](https://github.com/rudderlabs/rudder-server/commit/b9b1a2120f4279bec4de2594a2183d82b59f0a6c))

## [1.51.3](https://github.com/rudderlabs/rudder-server/compare/v1.51.2...v1.51.3) (2025-06-11)


### Bug Fixes

* warehouse transformations deep copying arguments ([#5979](https://github.com/rudderlabs/rudder-server/issues/5979)) ([64c3c42](https://github.com/rudderlabs/rudder-server/commit/64c3c422950a2306b2f38d9ebcc335a78392fb27))

## [1.51.2](https://github.com/rudderlabs/rudder-server/compare/v1.51.1...v1.51.2) (2025-06-11)


### Bug Fixes

* duplicates in snowpipe streaming due to stale channel cache ([#5957](https://github.com/rudderlabs/rudder-server/issues/5957)) ([af37cde](https://github.com/rudderlabs/rudder-server/commit/af37cdefe6454f05c5a3380ccea6677af26f611e))

## [1.51.1](https://github.com/rudderlabs/rudder-server/compare/v1.51.0...v1.51.1) (2025-06-10)


### Bug Fixes

* gcs file deletion timing out ([#5951](https://github.com/rudderlabs/rudder-server/issues/5951)) ([b0d3f88](https://github.com/rudderlabs/rudder-server/commit/b0d3f881569332df8aca20eb72958e4c18c09b4d))

## [1.51.0](https://github.com/rudderlabs/rudder-server/compare/v1.50.0...v1.51.0) (2025-06-09)


### Features

* integrate the transformer client with cslb for source transformations ([#5881](https://github.com/rudderlabs/rudder-server/issues/5881)) ([53b8156](https://github.com/rudderlabs/rudder-server/commit/53b8156cc5dece3fd9ea391bd25423b4dc78a249))
* triggers deployment for staging and hosted releases ([#5950](https://github.com/rudderlabs/rudder-server/issues/5950)) ([c8d849e](https://github.com/rudderlabs/rudder-server/commit/c8d849ef08a6f2f4449dd9532789bc43ba31e28f))


### Bug Fixes

* block internal IP access as destination ([#5888](https://github.com/rudderlabs/rudder-server/issues/5888)) ([a0a4b91](https://github.com/rudderlabs/rudder-server/commit/a0a4b91a786d70bd6ae24da1a3444ea1ef3110f3))
* collected metric named router_process_jobs_count collides with previously collected histogram named router_process_jobs ([#5966](https://github.com/rudderlabs/rudder-server/issues/5966)) ([d60d224](https://github.com/rudderlabs/rudder-server/commit/d60d2243efdce148cb0dc1c1b58b1b8b0759b709))
* **processor:** throughput stalling due to mutex deadlock on full connection pool ([#5919](https://github.com/rudderlabs/rudder-server/issues/5919)) ([b18df16](https://github.com/rudderlabs/rudder-server/commit/b18df16c9c29e474277a3685f83a2c75863a97c0))
* router request failing with unsupported media type error ([#5968](https://github.com/rudderlabs/rudder-server/issues/5968)) ([edaa10c](https://github.com/rudderlabs/rudder-server/commit/edaa10c3f70a7d1727f64228a1103bf0fb264ffb))
* under reporting of load files when using upload id ([#5889](https://github.com/rudderlabs/rudder-server/issues/5889)) ([4a3a11c](https://github.com/rudderlabs/rudder-server/commit/4a3a11c33ac7e29419e192fc9edb3883f888a38c))
* under reporting of load files when using upload id ([#5889](https://github.com/rudderlabs/rudder-server/issues/5889)) ([#5906](https://github.com/rudderlabs/rudder-server/issues/5906)) ([4f300cf](https://github.com/rudderlabs/rudder-server/commit/4f300cf701dbd1c91711475c0244e6a61d6d7864))
* use jsonrs stdlib for encoding warehouse transformations ([#5945](https://github.com/rudderlabs/rudder-server/issues/5945)) ([0963a17](https://github.com/rudderlabs/rudder-server/commit/0963a17b2f7c005ce671a5a41841d6142075b3ad))
* warehouse transformations geo enrichment as string ([#5907](https://github.com/rudderlabs/rudder-server/issues/5907)) ([4f300cf](https://github.com/rudderlabs/rudder-server/commit/4f300cf701dbd1c91711475c0244e6a61d6d7864))
* warehouse transformations responses ordering ([#5954](https://github.com/rudderlabs/rudder-server/issues/5954)) ([ea1a527](https://github.com/rudderlabs/rudder-server/commit/ea1a527a51b4a6262175f05ef9f9725c0c8acc6a))


### Miscellaneous

* add config to disable load table stats for clickhouse ([#5932](https://github.com/rudderlabs/rudder-server/issues/5932)) ([55c26f2](https://github.com/rudderlabs/rudder-server/commit/55c26f289029314d31cda3fdb28aa36415f78442))
* add event delivery metrics for async destinations ([#5930](https://github.com/rudderlabs/rudder-server/issues/5930)) ([7e9f1b5](https://github.com/rudderlabs/rudder-server/commit/7e9f1b527e3c6fe28bb16418f5029b988acb5c4e))
* add new metric regulation_worker_deletion_status_count ([#5939](https://github.com/rudderlabs/rudder-server/issues/5939)) ([1aa00f9](https://github.com/rudderlabs/rudder-server/commit/1aa00f9582da393487d68809008635f2772adcf2))
* add test case for dynamic config pattern with numeric default value ([#5904](https://github.com/rudderlabs/rudder-server/issues/5904)) ([9cd7180](https://github.com/rudderlabs/rudder-server/commit/9cd718077a9d7d991efa68dfa67de3e395e97aa6))
* clean up destinationInfo from refreshTokenParams ([#5897](https://github.com/rudderlabs/rudder-server/issues/5897)) ([4eb40cd](https://github.com/rudderlabs/rudder-server/commit/4eb40cd7e8a55a63f60c2c2edac02c028538bb6d))
* **deps:** bump github.com/apache/pulsar-client-go from 0.15.1-candidate-2 to 0.15.1 ([#5895](https://github.com/rudderlabs/rudder-server/issues/5895)) ([4a3a11c](https://github.com/rudderlabs/rudder-server/commit/4a3a11c33ac7e29419e192fc9edb3883f888a38c))
* fix aws sdk v2 ([#5928](https://github.com/rudderlabs/rudder-server/issues/5928)) ([e5b0ab4](https://github.com/rudderlabs/rudder-server/commit/e5b0ab403dec48368b7751873554863def00823f))
* flakiness in upload jobs count ([#5913](https://github.com/rudderlabs/rudder-server/issues/5913)) ([b167104](https://github.com/rudderlabs/rudder-server/commit/b167104a7c3873514feeb54d62b403a8f5f44b33))
* proc sample store uploader ([#5917](https://github.com/rudderlabs/rudder-server/issues/5917)) ([2e3b796](https://github.com/rudderlabs/rudder-server/commit/2e3b7965146f3e658bab0407dc286d8440abc10b))
* remove unused schemas repo in warehouse router ([#5879](https://github.com/rudderlabs/rudder-server/issues/5879)) ([4e96935](https://github.com/rudderlabs/rudder-server/commit/4e96935f505063d78d1740bad26ac53620542396))
* **router:** adaptive throttler decreasing throttling rate dynamically based on current throttled rate ([#5931](https://github.com/rudderlabs/rudder-server/issues/5931)) ([3d3b5b3](https://github.com/rudderlabs/rudder-server/commit/3d3b5b354cf963c33a73f48c27c324fb3b59ce93))
* **router:** use different stats for capturing process stage jobs and requests ([#5944](https://github.com/rudderlabs/rudder-server/issues/5944)) ([6728b2a](https://github.com/rudderlabs/rudder-server/commit/6728b2a0d5edd9203c2ff2d8cec8e1ccc458e3d1))
* use zero transport on new common reporting client ([#5959](https://github.com/rudderlabs/rudder-server/issues/5959)) ([d35e2cc](https://github.com/rudderlabs/rudder-server/commit/d35e2ccb4a9962421a914ee10eb4d093a5d8b4f0))
* warehouse transformations json diff with encoding ([#5937](https://github.com/rudderlabs/rudder-server/issues/5937)) ([2e3b796](https://github.com/rudderlabs/rudder-server/commit/2e3b7965146f3e658bab0407dc286d8440abc10b))

## [1.50.6](https://github.com/rudderlabs/rudder-server/compare/v1.50.5...v1.50.6) (2025-06-09)


### Bug Fixes

* warehouse transformations responses ordering ([#5954](https://github.com/rudderlabs/rudder-server/issues/5954)) ([0fed576](https://github.com/rudderlabs/rudder-server/commit/0fed576e1a8c823f99024e08c53edfb656984904))

## [1.50.5](https://github.com/rudderlabs/rudder-server/compare/v1.50.4...v1.50.5) (2025-06-05)


### Miscellaneous

* add config to disable load table stats for clickhouse ([#5932](https://github.com/rudderlabs/rudder-server/issues/5932)) ([69c9345](https://github.com/rudderlabs/rudder-server/commit/69c93458424cf42d5c0f597154d97ba3d21b7217))

## [1.50.4](https://github.com/rudderlabs/rudder-server/compare/v1.50.3...v1.50.4) (2025-06-04)


### Bug Fixes

* use jsonrs stdlib for encoding warehouse transformations ([#5945](https://github.com/rudderlabs/rudder-server/issues/5945)) ([055b7de](https://github.com/rudderlabs/rudder-server/commit/055b7debc4c31e7915ed6a0a8fa3391f0dd8422c))

## [1.50.3](https://github.com/rudderlabs/rudder-server/compare/v1.50.2...v1.50.3) (2025-06-04)


### Miscellaneous

* proc sample store uploader ([#5917](https://github.com/rudderlabs/rudder-server/issues/5917)) ([39c8e46](https://github.com/rudderlabs/rudder-server/commit/39c8e46fc4b94b9e9fa08cd2c3dabf7b5e05e137))
* warehouse transformations json diff with encoding ([#5937](https://github.com/rudderlabs/rudder-server/issues/5937)) ([bf75a96](https://github.com/rudderlabs/rudder-server/commit/bf75a96202457e5e77662052a933f0fa52468d43))

## [1.50.2](https://github.com/rudderlabs/rudder-server/compare/v1.50.1...v1.50.2) (2025-05-28)


### Bug Fixes

* **processor:** throughput stalling due to mutex deadlock on full connection pool ([#5919](https://github.com/rudderlabs/rudder-server/issues/5919)) ([a29dd15](https://github.com/rudderlabs/rudder-server/commit/a29dd1581a3785b7804b3772047741a851dbf41e))

## [1.50.1](https://github.com/rudderlabs/rudder-server/compare/v1.50.0...v1.50.1) (2025-05-27)


### Bug Fixes

* under reporting of load files when using upload id ([#5889](https://github.com/rudderlabs/rudder-server/issues/5889)) ([#5906](https://github.com/rudderlabs/rudder-server/issues/5906)) ([84029f7](https://github.com/rudderlabs/rudder-server/commit/84029f723e50d4f11de91c39e48d366975fb4411))
* warehouse transformations geo enrichment as string ([#5907](https://github.com/rudderlabs/rudder-server/issues/5907)) ([4caf359](https://github.com/rudderlabs/rudder-server/commit/4caf359c9006d4b702df5e5356b0d416333a5170))

## [1.50.0](https://github.com/rudderlabs/rudder-server/compare/v1.49.0...v1.50.0) (2025-05-26)


### Features

* implement aws v2 implementation ([#5852](https://github.com/rudderlabs/rudder-server/issues/5852)) ([18fd4fb](https://github.com/rudderlabs/rudder-server/commit/18fd4fba5fdf836e532bba7cc6f4ac3781adaf53))


### Bug Fixes

* do not panic for invalid router payload ([#5880](https://github.com/rudderlabs/rudder-server/issues/5880)) ([f4a0e7c](https://github.com/rudderlabs/rudder-server/commit/f4a0e7c9df55aaaf1b10586641b0e6b8df4e82e3))
* error gathering metrics, metric was collected before with the same name and label values ([#5900](https://github.com/rudderlabs/rudder-server/issues/5900)) ([422f45b](https://github.com/rudderlabs/rudder-server/commit/422f45bdaa43054c6eb4567b1cd3ea06ad792799))
* handle missing eventUpload config gracefully ([#5898](https://github.com/rudderlabs/rudder-server/issues/5898)) ([05a926d](https://github.com/rudderlabs/rudder-server/commit/05a926db814f34c9cf6fcb874e322129a27679bf))
* server panicking with invalid byte sequence for encoding utf8 0x00 ([#5882](https://github.com/rudderlabs/rudder-server/issues/5882)) ([4c1a0de](https://github.com/rudderlabs/rudder-server/commit/4c1a0de1709964c36021d11a4fb6928fbbb854e6))
* skip source_id when fetching warehouse schema from database ([#5886](https://github.com/rudderlabs/rudder-server/issues/5886)) ([092ee2a](https://github.com/rudderlabs/rudder-server/commit/092ee2aa719803ebdc63542f7b758efb103896c4))
* warehouse pending tables to skip ([#5867](https://github.com/rudderlabs/rudder-server/issues/5867)) ([864fd49](https://github.com/rudderlabs/rudder-server/commit/864fd49b1635d0443d5d2ab27bb09399c2cd77bb))
* warehouse transformations ([#5875](https://github.com/rudderlabs/rudder-server/issues/5875)) ([715ccfa](https://github.com/rudderlabs/rudder-server/commit/715ccfa9c6da279395e8bf8541c1a71ffa1cb94b))


### Miscellaneous

* **deps:** bump the go-deps group across 1 directory with 25 updates ([#5890](https://github.com/rudderlabs/rudder-server/issues/5890)) ([3c4ddd8](https://github.com/rudderlabs/rudder-server/commit/3c4ddd8925fc1ad1ae15ffcdbec9fe9b7125017a))
* **jobsdb:** migrate incomplete datasets in pairs excluding completed ones ([#5876](https://github.com/rudderlabs/rudder-server/issues/5876)) ([9d8b573](https://github.com/rudderlabs/rudder-server/commit/9d8b573fe085b015b0390296442262518b852873))
* **jobsdb:** remove support for jobDoneMigrateThres ([#5873](https://github.com/rudderlabs/rudder-server/issues/5873)) ([4745d2b](https://github.com/rudderlabs/rudder-server/commit/4745d2b1a91f27261c9a381d78c949a49d4f3c02))
* make reporting client params configurable ([#5891](https://github.com/rudderlabs/rudder-server/issues/5891)) ([39f7e75](https://github.com/rudderlabs/rudder-server/commit/39f7e7559e2a7f44746271bef7f64d697d57afe0))
* move house keeping action to commit sha ([#5885](https://github.com/rudderlabs/rudder-server/issues/5885)) ([d379e82](https://github.com/rudderlabs/rudder-server/commit/d379e820075223e728047624c25fa847fe3dd0b9))
* refactor config change dtype for config to json.RawMessage ([#5874](https://github.com/rudderlabs/rudder-server/issues/5874)) ([940adb0](https://github.com/rudderlabs/rudder-server/commit/940adb02853374a7e23e11e2cb858f2ff457fc8d))
* refactor webhook pkg to make it reusable in other repos ([#5594](https://github.com/rudderlabs/rudder-server/issues/5594)) ([1ee57bc](https://github.com/rudderlabs/rudder-server/commit/1ee57bc4dc91c0389ff7cdd63d37a0aa7c03c77a))
* remove redundant structure for account with definition ([#5872](https://github.com/rudderlabs/rudder-server/issues/5872)) ([89bc62b](https://github.com/rudderlabs/rudder-server/commit/89bc62bd9ab21c546be4b9acb7f94c5f240a3ef3))
* remove support for transformer-based kafka batching ([#5870](https://github.com/rudderlabs/rudder-server/issues/5870)) ([60a571c](https://github.com/rudderlabs/rudder-server/commit/60a571cea9359db1e949f2e4c40ba85ca038a0a6))
* revert support new consent resolution strategy values ([#5855](https://github.com/rudderlabs/rudder-server/issues/5855)) ([c7e3b37](https://github.com/rudderlabs/rudder-server/commit/c7e3b37e1eeaef04c31fb37b5557208178953cc4))
* revert use account to decide oauth type of a destination ([#5861](https://github.com/rudderlabs/rudder-server/issues/5861)) ([6232755](https://github.com/rudderlabs/rudder-server/commit/6232755882293157539ad003f11eb7bbc67c2a78))
* **router:** additional observability metrics ([#5887](https://github.com/rudderlabs/rudder-server/issues/5887)) ([da3ba3c](https://github.com/rudderlabs/rudder-server/commit/da3ba3c5cdbf7e863aac65ae7649b178e0c91cde))
* sync release v1.49.0 to main branch ([#5851](https://github.com/rudderlabs/rudder-server/issues/5851)) ([78cc5a9](https://github.com/rudderlabs/rudder-server/commit/78cc5a962e30ade3840597f5b597b01846eabb67))
* use jsonrs from rudder-go-kit ([#5869](https://github.com/rudderlabs/rudder-server/issues/5869)) ([39064af](https://github.com/rudderlabs/rudder-server/commit/39064af0c0f6e7346d7003da45c024dec3228f26))

## [1.49.5](https://github.com/rudderlabs/rudder-server/compare/v1.49.4...v1.49.5) (2025-05-21)


### Bug Fixes

* server panicking with invalid byte sequence for encoding utf8 0x00 ([#5882](https://github.com/rudderlabs/rudder-server/issues/5882)) ([323febf](https://github.com/rudderlabs/rudder-server/commit/323febf2cb97dbb5af922edbd56a60fb749077d7))

## [1.49.4](https://github.com/rudderlabs/rudder-server/compare/v1.49.3...v1.49.4) (2025-05-21)


### Bug Fixes

* warehouse transformations ([#5875](https://github.com/rudderlabs/rudder-server/issues/5875)) ([a22f901](https://github.com/rudderlabs/rudder-server/commit/a22f90110be3895fd888ab36573feb0cf99e79a4))

## [1.49.3](https://github.com/rudderlabs/rudder-server/compare/v1.49.2...v1.49.3) (2025-05-19)


### Bug Fixes

* warehouse pending tables to skip ([#5867](https://github.com/rudderlabs/rudder-server/issues/5867)) ([6133dbc](https://github.com/rudderlabs/rudder-server/commit/6133dbc52aeaf2ca8fc2d164500c3e44851a0d8c))

## [1.49.2](https://github.com/rudderlabs/rudder-server/compare/v1.49.1...v1.49.2) (2025-05-15)


### Miscellaneous

* revert use account to decide oauth type of a destination ([#5861](https://github.com/rudderlabs/rudder-server/issues/5861)) ([1d0378b](https://github.com/rudderlabs/rudder-server/commit/1d0378b802772754b7ecad46752f3748ffcef007))

## [1.49.1](https://github.com/rudderlabs/rudder-server/compare/v1.49.0...v1.49.1) (2025-05-15)


### Miscellaneous

* revert support new consent resolution strategy values ([#5855](https://github.com/rudderlabs/rudder-server/issues/5855)) ([8e29ed3](https://github.com/rudderlabs/rudder-server/commit/8e29ed38ab99e3bc728088116deb5d168f2858cb))

## [1.49.0](https://github.com/rudderlabs/rudder-server/compare/v1.48.0...v1.49.0) (2025-05-13)


### Features

* add dynamic config existence flag for destinations ([#5821](https://github.com/rudderlabs/rudder-server/issues/5821)) ([1b4ea06](https://github.com/rudderlabs/rudder-server/commit/1b4ea066d8101b1a72f055c1e0cb32353bcfeda2))
* add support for processing of upload_v2 job type by slave ([#5796](https://github.com/rudderlabs/rudder-server/issues/5796)) ([67988d1](https://github.com/rudderlabs/rudder-server/commit/67988d18a64e89b525ba4b566335a47351cd95d9))
* batch staging files for creating upload_v2 notifier jobs ([#5765](https://github.com/rudderlabs/rudder-server/issues/5765)) ([7dc3a45](https://github.com/rudderlabs/rudder-server/commit/7dc3a45c4adef714debacb677595bdf566750b09))
* enable worker-based kafka client batching ([#5788](https://github.com/rudderlabs/rudder-server/issues/5788)) ([66dc19f](https://github.com/rudderlabs/rudder-server/commit/66dc19f7d8e2e844736a617c257a6e2945bfeae5))
* support claim renewal in notifier jobs ([#5818](https://github.com/rudderlabs/rudder-server/issues/5818)) ([a499d9c](https://github.com/rudderlabs/rudder-server/commit/a499d9c07931cb42ed9803d7c9b0a0cc7c21dff5))
* support new consent resolution strategy values ([#5798](https://github.com/rudderlabs/rudder-server/issues/5798)) ([181b95b](https://github.com/rudderlabs/rudder-server/commit/181b95ba3b74c81beb6334d95b9fc93c9b878577))
* update config to add account details with destination in workspaceConfig ([#5753](https://github.com/rudderlabs/rudder-server/issues/5753)) ([dbd46bf](https://github.com/rudderlabs/rudder-server/commit/dbd46bfe4a075d6d4176ac9d5868076c4414a889))
* update contract for account and accountDefinition ([#5830](https://github.com/rudderlabs/rudder-server/issues/5830)) ([c704b07](https://github.com/rudderlabs/rudder-server/commit/c704b0714aaa172e31b28f01011fb24bf50eb848))
* use account to decide oauth type of a destination ([#5810](https://github.com/rudderlabs/rudder-server/issues/5810)) ([9165e8c](https://github.com/rudderlabs/rudder-server/commit/9165e8cc3e0978cc0a810e2170815de532e0b108))


### Bug Fixes

* add check for nil secret on oauthv2 ([#5807](https://github.com/rudderlabs/rudder-server/issues/5807)) ([fbc4abe](https://github.com/rudderlabs/rudder-server/commit/fbc4abe72fe2b684b316b9ccd33fc8ddbd4ae697))
* convert bad request errors to 500 errors in oauth interceptor to prevent panics ([#5813](https://github.com/rudderlabs/rudder-server/issues/5813)) ([3a08ec4](https://github.com/rudderlabs/rudder-server/commit/3a08ec4f3f7ccf4246e70ef5b982fba6c72f07de))
* embedded transformations upload ([#5848](https://github.com/rudderlabs/rudder-server/issues/5848)) ([0b19968](https://github.com/rudderlabs/rudder-server/commit/0b19968920685079e2358a95d6502e75155c54f4))
* **jobsdb:** completed datasets don't get deleted without a pair ([#5793](https://github.com/rudderlabs/rudder-server/issues/5793)) ([54aee71](https://github.com/rudderlabs/rudder-server/commit/54aee71bfb586c30be32e03292c017e460f90822))
* reporting common client path with query ([#5842](https://github.com/rudderlabs/rudder-server/issues/5842)) ([c068920](https://github.com/rudderlabs/rudder-server/commit/c068920d6224631224dca22dfc77412cbfb9b1ec))
* transformer client recycle ttl bound to connection idle timeout ([#5800](https://github.com/rudderlabs/rudder-server/issues/5800)) ([b13f92c](https://github.com/rudderlabs/rudder-server/commit/b13f92cc87fa0d2154599704c0fb1ecb70440c85))
* update account type to remove id which we are getting as map key ([#5835](https://github.com/rudderlabs/rudder-server/issues/5835)) ([bc52242](https://github.com/rudderlabs/rudder-server/commit/bc52242c45af55e22483951fc869ee0d7a56dcd1))
* ut mirroring race condition ([#5824](https://github.com/rudderlabs/rudder-server/issues/5824)) ([a4d579f](https://github.com/rudderlabs/rudder-server/commit/a4d579f85334805d5043cb5d7e1a7c057a7eb5a2))
* warehouse cached schema mismatch ([#5805](https://github.com/rudderlabs/rudder-server/issues/5805)) ([4656247](https://github.com/rudderlabs/rudder-server/commit/465624782e9abc6761ad0450dcdd61e4a1b74052))
* warehouse transformations mismatches ([#5779](https://github.com/rudderlabs/rudder-server/issues/5779)) ([01a7b83](https://github.com/rudderlabs/rudder-server/commit/01a7b838f885b55c4c9138a4e29f041d0ca449ae))


### Miscellaneous

* **deps:** bump github.com/snowflakedb/gosnowflake from 1.13.2 to 1.13.3 in the go_modules group ([#5787](https://github.com/rudderlabs/rudder-server/issues/5787)) ([41db33e](https://github.com/rudderlabs/rudder-server/commit/41db33e1b4737fd7b62ebd9b33fe5cd0b0ffb3a3))
* **deps:** bump golangci/golangci-lint-action from 7 to 8 ([#5815](https://github.com/rudderlabs/rudder-server/issues/5815)) ([bf3e808](https://github.com/rudderlabs/rudder-server/commit/bf3e808657c91f3339d6b73b425c1795103fcbf4))
* enrich event with bot details ([#5836](https://github.com/rudderlabs/rudder-server/issues/5836)) ([6035658](https://github.com/rudderlabs/rudder-server/commit/60356586ed35455d0331478caa9eab4755cf837c))
* **jobsdb:** cache distinct parameters query result for all datasets except last ([#5752](https://github.com/rudderlabs/rudder-server/issues/5752)) ([e85811e](https://github.com/rudderlabs/rudder-server/commit/e85811ec7d82e22969181a4abbd3da01bc7c5b7c))
* migrate from denisenkom/go-mssqldb to microsoft/go-mssqldb ([#5776](https://github.com/rudderlabs/rudder-server/issues/5776)) ([dbd46bf](https://github.com/rudderlabs/rudder-server/commit/dbd46bfe4a075d6d4176ac9d5868076c4414a889))
* revert synapse staging table with max varchar length ([#5817](https://github.com/rudderlabs/rudder-server/issues/5817)) ([2418329](https://github.com/rudderlabs/rudder-server/commit/24183299659a9a8a15894fa53df0ebdb2f45c265))
* **router:** support destination-specific configuration overrides for all options ([#5841](https://github.com/rudderlabs/rudder-server/issues/5841)) ([695cf53](https://github.com/rudderlabs/rudder-server/commit/695cf53c44a1967189d804e5b0fcd0d13f46921a))
* synapse staging table with max varchar length ([#5775](https://github.com/rudderlabs/rudder-server/issues/5775)) ([2fc5384](https://github.com/rudderlabs/rudder-server/commit/2fc5384a1bbecbb67966e7e8dd9007e360fde175))
* update accountDefination type with authenticationType ([#5791](https://github.com/rudderlabs/rudder-server/issues/5791)) ([2a24e59](https://github.com/rudderlabs/rudder-server/commit/2a24e593350bb5401d9bee891b282566459aea15))
* update rudder-go-kit to 0.49.2 ([#5832](https://github.com/rudderlabs/rudder-server/issues/5832)) ([01a7b83](https://github.com/rudderlabs/rudder-server/commit/01a7b838f885b55c4c9138a4e29f041d0ca449ae))
* upload embedded dt response difference samples to s3 ([#5792](https://github.com/rudderlabs/rudder-server/issues/5792)) ([c81001f](https://github.com/rudderlabs/rudder-server/commit/c81001f94e1187b0e4ec661ab37f88501b171bd0))
* warehouse transformer migration to embedded destination transformer package ([#5827](https://github.com/rudderlabs/rudder-server/issues/5827)) ([e124bb0](https://github.com/rudderlabs/rudder-server/commit/e124bb0f846d1f21a6acc2c7eefed9aa09569a73))
* warehouse transformer sample diff ([#5837](https://github.com/rudderlabs/rudder-server/issues/5837)) ([8af55de](https://github.com/rudderlabs/rudder-server/commit/8af55de0e8306e977470627b90051c0f7f36cbd7))
* warehouse transformer uploader ([#5828](https://github.com/rudderlabs/rudder-server/issues/5828)) ([fc640bf](https://github.com/rudderlabs/rudder-server/commit/fc640bf96a6af9ec9bbd988219126413ecd2580c))
* webhook integration test module upgrade ([#5665](https://github.com/rudderlabs/rudder-server/issues/5665)) ([f4130d1](https://github.com/rudderlabs/rudder-server/commit/f4130d161575f4698b71b22b4e14221ed8c9ea0e))

## [1.48.5](https://github.com/rudderlabs/rudder-server/compare/v1.48.4...v1.48.5) (2025-05-08)


### Bug Fixes

* warehouse transformations mismatches ([#5779](https://github.com/rudderlabs/rudder-server/issues/5779)) ([1b1887e](https://github.com/rudderlabs/rudder-server/commit/1b1887e56d1a94bf98b394ed22a7dd9e28d2dea7))


### Miscellaneous

* update rudder-go-kit to 0.49.2 ([#5832](https://github.com/rudderlabs/rudder-server/issues/5832)) ([cf03595](https://github.com/rudderlabs/rudder-server/commit/cf03595ccf30a241fa4cae399dcacc8f9aff72a2))
* upgrade rudder-go-kit to v0.50.1 ([#5831](https://github.com/rudderlabs/rudder-server/issues/5831)) ([4c7f313](https://github.com/rudderlabs/rudder-server/commit/4c7f3130c7c2aaf50f492a52256448c6e64c30c1))

## [1.48.4](https://github.com/rudderlabs/rudder-server/compare/v1.48.3...v1.48.4) (2025-05-05)


### Bug Fixes

* warehouse cached schema mismatch ([#5805](https://github.com/rudderlabs/rudder-server/issues/5805)) ([1d3abfd](https://github.com/rudderlabs/rudder-server/commit/1d3abfd961c12bc4a31c97f96b67f049d4a9cdde))

## [1.48.3](https://github.com/rudderlabs/rudder-server/compare/v1.48.2...v1.48.3) (2025-05-02)


### Bug Fixes

* add check for nil secret on oauthv2 ([#5807](https://github.com/rudderlabs/rudder-server/issues/5807)) ([9f82e4d](https://github.com/rudderlabs/rudder-server/commit/9f82e4d31f0f3b4aecc1907d9df1714caf4ef2ea))

## [1.48.2](https://github.com/rudderlabs/rudder-server/compare/v1.48.1...v1.48.2) (2025-05-02)


### Bug Fixes

* transformer client recycle ttl bound to connection idle timeout ([#5800](https://github.com/rudderlabs/rudder-server/issues/5800)) ([83597c4](https://github.com/rudderlabs/rudder-server/commit/83597c4e4bd79e03429da9beb96f6f6e9cf5ea0d))

## [1.48.1](https://github.com/rudderlabs/rudder-server/compare/v1.48.0...v1.48.1) (2025-04-30)


### Bug Fixes

* **jobsdb:** completed datasets don't get deleted without a pair ([#5793](https://github.com/rudderlabs/rudder-server/issues/5793)) ([a0041e6](https://github.com/rudderlabs/rudder-server/commit/a0041e683046476cc955552454547033cf05dc01))

## [1.48.0](https://github.com/rudderlabs/rudder-server/compare/v1.47.0...v1.48.0) (2025-04-28)


### Features

* introduce common http client for reporting ([#5669](https://github.com/rudderlabs/rudder-server/issues/5669)) ([594bdce](https://github.com/rudderlabs/rudder-server/commit/594bdce9d4b04b5a15c661bd6f7ae9a875b56977))
* populate bytesPerTable for warehouse process API ([#5737](https://github.com/rudderlabs/rudder-server/issues/5737)) ([fd46379](https://github.com/rudderlabs/rudder-server/commit/fd4637910b28935cc9ba1c6dc62d15086dfdd08b))
* query load files using upload_id instead of staging_file_id ([#5700](https://github.com/rudderlabs/rudder-server/issues/5700)) ([3749ba9](https://github.com/rudderlabs/rudder-server/commit/3749ba96e6d0e75e9286d49e07527fb73e3b8a21))
* support for creating upload v2 notifier jobs ([#5729](https://github.com/rudderlabs/rudder-server/issues/5729)) ([dbc830f](https://github.com/rudderlabs/rudder-server/commit/dbc830f2aab30f9bc3371ee18ea667e08db2ea3b))
* use header augmenter for router transformer client ([#5640](https://github.com/rudderlabs/rudder-server/issues/5640)) ([3749ba9](https://github.com/rudderlabs/rudder-server/commit/3749ba96e6d0e75e9286d49e07527fb73e3b8a21))


### Bug Fixes

* httplb client doesn't respect connection limits ([#5773](https://github.com/rudderlabs/rudder-server/issues/5773)) ([ef0a15e](https://github.com/rudderlabs/rudder-server/commit/ef0a15e0b7b79f3bcb1eb3b4069c90afe71da34c))
* jobsdb payload limit used compressed column sizes instead of actual payload length ([#5723](https://github.com/rudderlabs/rudder-server/issues/5723)) ([c711b25](https://github.com/rudderlabs/rudder-server/commit/c711b25cac2e03b12c356244cbd4e8f9f7ced390))
* race condition in table schema updates causing incorrect schema to be saved ([#5756](https://github.com/rudderlabs/rudder-server/issues/5756)) ([f5ab51a](https://github.com/rudderlabs/rudder-server/commit/f5ab51a0c2407a4d79cd86ab2e7eebe7104021e2))
* use copy to load table in append mode for redshift([#5743](https://github.com/rudderlabs/rudder-server/issues/5743)) ([877da25](https://github.com/rudderlabs/rudder-server/commit/877da256a894df506ca8e5ab4e5a4b9896ae77dd))
* use warehouse transformer event instead of using processor event ([#5764](https://github.com/rudderlabs/rudder-server/issues/5764)) ([f51e260](https://github.com/rudderlabs/rudder-server/commit/f51e260baf5f79a723d14a373052e32264a71a4e))
* version downgrade for databricks-sql-go to 1.6.1 ([#5741](https://github.com/rudderlabs/rudder-server/issues/5741)) ([c711b25](https://github.com/rudderlabs/rudder-server/commit/c711b25cac2e03b12c356244cbd4e8f9f7ced390))
* warehouse extracting messageId and receivedAt from event payload ([#5757](https://github.com/rudderlabs/rudder-server/issues/5757)) ([f5ab51a](https://github.com/rudderlabs/rudder-server/commit/f5ab51a0c2407a4d79cd86ab2e7eebe7104021e2))


### Miscellaneous

* add destination type in metrics ([#5727](https://github.com/rudderlabs/rudder-server/issues/5727)) ([fa38f34](https://github.com/rudderlabs/rudder-server/commit/fa38f34b7790e27150a469774273a4a9a1675873))
* **batchrouter:** limiter cleanup adjust stats and use harmonized config ([#5783](https://github.com/rudderlabs/rudder-server/issues/5783)) ([96aba9d](https://github.com/rudderlabs/rudder-server/commit/96aba9d2c213d01eca8deda774eed04204e9db02))
* change jobsdb payload column type default to text ([#5746](https://github.com/rudderlabs/rudder-server/issues/5746)) ([0f436e7](https://github.com/rudderlabs/rudder-server/commit/0f436e79c2fc164466fa02035eff5228596da823))
* configure pubsub publish settings ([#5755](https://github.com/rudderlabs/rudder-server/issues/5755)) ([e481992](https://github.com/rudderlabs/rudder-server/commit/e4819927e965c074d6de2a4fdd8b456d62cbe674))
* **deps:** bump google.golang.org/api from 0.228.0 to 0.229.0 in the frequent group ([#5734](https://github.com/rudderlabs/rudder-server/issues/5734)) ([32854cc](https://github.com/rudderlabs/rudder-server/commit/32854cc6f1229cb2c6e0a6bc1d488c53efac5d0f))
* **deps:** bump the frequent group with 3 updates ([#5769](https://github.com/rudderlabs/rudder-server/issues/5769)) ([12b7d96](https://github.com/rudderlabs/rudder-server/commit/12b7d96e0d0a7cfe663fef21beeb6cb0bd426d05))
* disable transformer compaction by default ([#5766](https://github.com/rudderlabs/rudder-server/issues/5766)) ([c504aa0](https://github.com/rudderlabs/rudder-server/commit/c504aa05133971cf00295d1378a1b69af3553dc5))
* granular configuration for adaptive rate limiting ([#5739](https://github.com/rudderlabs/rudder-server/issues/5739)) ([c711b25](https://github.com/rudderlabs/rudder-server/commit/c711b25cac2e03b12c356244cbd4e8f9f7ced390))
* improve BRT performance ([#5730](https://github.com/rudderlabs/rudder-server/issues/5730)) ([61642c8](https://github.com/rudderlabs/rudder-server/commit/61642c82b324bdbed3ecb3b13c098aca9b00d5d0))
* **jobsdb:** remove jobMinRowsMigrateThres configuration option ([#5763](https://github.com/rudderlabs/rudder-server/issues/5763)) ([5d2fae9](https://github.com/rudderlabs/rudder-server/commit/5d2fae9cb2ca6dab5bfe2384a55fd29064fb44c4))
* processor UT mirroring ([#5710](https://github.com/rudderlabs/rudder-server/issues/5710)) ([f4f056c](https://github.com/rudderlabs/rudder-server/commit/f4f056c28cfb45ae21aa5396d779cce167042be2))
* remove payload logging ([#5447](https://github.com/rudderlabs/rudder-server/issues/5447)) ([8e08c11](https://github.com/rudderlabs/rudder-server/commit/8e08c11b5547cadf7059be074ea43bc3ca65e864))
* trim down tracking plan validation payload ([#5749](https://github.com/rudderlabs/rudder-server/issues/5749)) ([e711579](https://github.com/rudderlabs/rudder-server/commit/e711579eac45033cd8138cbd24172b15aae93bd0))
* use reloadable limiters ([#5744](https://github.com/rudderlabs/rudder-server/issues/5744)) ([d344d40](https://github.com/rudderlabs/rudder-server/commit/d344d406ad0b8489281727c40506cfcdabc59e46))
* use transformer compaction by default ([#5740](https://github.com/rudderlabs/rudder-server/issues/5740)) ([53792f2](https://github.com/rudderlabs/rudder-server/commit/53792f25451e949932b54ed5acc424816945466d))

## [1.47.2](https://github.com/rudderlabs/rudder-server/compare/v1.47.1...v1.47.2) (2025-04-23)


### Bug Fixes

* race condition in table schema updates causing incorrect schema to be saved ([#5756](https://github.com/rudderlabs/rudder-server/issues/5756)) ([5ec12a0](https://github.com/rudderlabs/rudder-server/commit/5ec12a074a76ea28d3bdcb80482abed0c62c2e9c))
* warehouse extracting messageId and receivedAt from event payload ([#5757](https://github.com/rudderlabs/rudder-server/issues/5757)) ([2532122](https://github.com/rudderlabs/rudder-server/commit/253212274862af9bf64eea4ee4d29bc987e5bde4))

## [1.47.1](https://github.com/rudderlabs/rudder-server/compare/v1.47.0...v1.47.1) (2025-04-16)


### Bug Fixes

* jobsdb payload limit used compressed column sizes instead of actual payload length ([#5723](https://github.com/rudderlabs/rudder-server/issues/5723)) ([966b8dd](https://github.com/rudderlabs/rudder-server/commit/966b8dd2d7aaca1241b8ac181e2c711b0341902d))
* version downgrade for databricks-sql-go to 1.6.1 ([#5741](https://github.com/rudderlabs/rudder-server/issues/5741)) ([09f2615](https://github.com/rudderlabs/rudder-server/commit/09f26152e7c766ba539afbc2541d2f1063b44861))


### Miscellaneous

* granular configuration for adaptive rate limiting ([#5739](https://github.com/rudderlabs/rudder-server/issues/5739)) ([5e6eb81](https://github.com/rudderlabs/rudder-server/commit/5e6eb8145a6540ad4e05934fb97860e54850bfd3))

## [1.47.0](https://github.com/rudderlabs/rudder-server/compare/v1.46.0...v1.47.0) (2025-04-14)


### Features

* add a common package for validation ([#5579](https://github.com/rudderlabs/rudder-server/issues/5579)) ([f2cee9d](https://github.com/rudderlabs/rudder-server/commit/f2cee9dc1fd4363eca36cabba0b5bbd485691497))
* add support for table size metadata in warehouse /v1/process API ([#5705](https://github.com/rudderlabs/rudder-server/issues/5705)) ([cbebd23](https://github.com/rudderlabs/rudder-server/commit/cbebd2349b3d81e72436db2ee0f802df708ea6a3))
* add tracer support to partition and pipeline workers ([#5668](https://github.com/rudderlabs/rudder-server/issues/5668)) ([a38b4f5](https://github.com/rudderlabs/rudder-server/commit/a38b4f5d06303621fd90b6e3c656482528ec3cdc))
* add upload_id column in wh_load_files table ([#5682](https://github.com/rudderlabs/rudder-server/issues/5682)) ([9def123](https://github.com/rudderlabs/rudder-server/commit/9def1237428115560260379a655935206c8c033e))
* embedded google pubsub transformer ([#5525](https://github.com/rudderlabs/rudder-server/issues/5525)) ([dcdb681](https://github.com/rudderlabs/rudder-server/commit/dcdb6815d99f08ed1cae8a1ae2e9e2d09470b616))
* embedded kafka transformer ([#5575](https://github.com/rudderlabs/rudder-server/issues/5575)) ([224228b](https://github.com/rudderlabs/rudder-server/commit/224228b0877ddb9c159cbff5314735faf216c2e6))
* **jobsdb:** introduce jobMinRowsLeftMigrateThres ([#5704](https://github.com/rudderlabs/rudder-server/issues/5704)) ([b1f4ce0](https://github.com/rudderlabs/rudder-server/commit/b1f4ce00f33248b4a6400d606a1ba6b1fb201a28))
* **processor:** concurrent store steps ([#5687](https://github.com/rudderlabs/rudder-server/issues/5687)) ([2435cba](https://github.com/rudderlabs/rudder-server/commit/2435cba3993300794d226131f87031cd4cf7a3a0))
* support compacted destination transformation payloads ([#5667](https://github.com/rudderlabs/rudder-server/issues/5667)) ([15ccaac](https://github.com/rudderlabs/rudder-server/commit/15ccaaceec0965e3bfbb17d0bedd963cb80335d2))


### Bug Fixes

* handle consent management filtering per connection ([#5718](https://github.com/rudderlabs/rudder-server/issues/5718)) ([69f1baf](https://github.com/rudderlabs/rudder-server/commit/69f1baff51e05c561f0b3122a020e315c62c37bc))
* handling isBlank for nested and empty arrays ([#5714](https://github.com/rudderlabs/rudder-server/issues/5714)) ([69f1baf](https://github.com/rudderlabs/rudder-server/commit/69f1baff51e05c561f0b3122a020e315c62c37bc))
* kafka message batching applies to Confluent Cloud and Azure Event Hub ([#5699](https://github.com/rudderlabs/rudder-server/issues/5699)) ([7d8cdb9](https://github.com/rudderlabs/rudder-server/commit/7d8cdb9704addb59fda769ebe99779cfb3df0a50))
* **router:** applying excessive read pressure to the database when jobs are being throttled ([#5685](https://github.com/rudderlabs/rudder-server/issues/5685)) ([f0e8b75](https://github.com/rudderlabs/rudder-server/commit/f0e8b75a6288c89dfe7b3f7ea711ef33a16d763e))
* snowflake fetch schema privileges ([#5692](https://github.com/rudderlabs/rudder-server/issues/5692)) ([0b83028](https://github.com/rudderlabs/rudder-server/commit/0b83028c9abd4182660c294d17a0caa0168120bd))
* unmarshalling error for staging files without bytes per table ([#5725](https://github.com/rudderlabs/rudder-server/issues/5725)) ([8c35d0a](https://github.com/rudderlabs/rudder-server/commit/8c35d0a75364f4cfc74fd7e283caba60046d8b1f))
* warehouse transformations comparisions ([#5694](https://github.com/rudderlabs/rudder-server/issues/5694)) ([0b83028](https://github.com/rudderlabs/rudder-server/commit/0b83028c9abd4182660c294d17a0caa0168120bd))
* warehouse transformations concurrent writes ([#5724](https://github.com/rudderlabs/rudder-server/issues/5724)) ([68e6309](https://github.com/rudderlabs/rudder-server/commit/68e630960c03a7d8dddb0f486a2ad7eead411cc8))
* warehouse transformations ordering for comparison ([#5670](https://github.com/rudderlabs/rudder-server/issues/5670)) ([28ba26e](https://github.com/rudderlabs/rudder-server/commit/28ba26e5ae8559f484c5f1eb970e2c3ac20c6e7a))
* warehouse transformations ordering while processing properties ([#5713](https://github.com/rudderlabs/rudder-server/issues/5713)) ([69f1baf](https://github.com/rudderlabs/rudder-server/commit/69f1baff51e05c561f0b3122a020e315c62c37bc))
* warehouse transformations valid timestamp formats and log file path ([#5707](https://github.com/rudderlabs/rudder-server/issues/5707)) ([69f1baf](https://github.com/rudderlabs/rudder-server/commit/69f1baff51e05c561f0b3122a020e315c62c37bc))


### Miscellaneous

* add sourceDef field to stats and related structures for enhanced observability ([#5660](https://github.com/rudderlabs/rudder-server/issues/5660)) ([632bfca](https://github.com/rudderlabs/rudder-server/commit/632bfcaff710493a192e2fa7a02f61d18c845bb7))
* avoid using reflections for warehouse transformations ([#5673](https://github.com/rudderlabs/rudder-server/issues/5673)) ([3290794](https://github.com/rudderlabs/rudder-server/commit/32907940c13508942dd3b7f950d72f4d50fab639))
* clean up tests because transformer defaults to v2 ([#5712](https://github.com/rudderlabs/rudder-server/issues/5712)) ([e9b96cf](https://github.com/rudderlabs/rudder-server/commit/e9b96cf964a51c39d9893b6df333c892e7a68d73))
* datetime detection ([#5675](https://github.com/rudderlabs/rudder-server/issues/5675)) ([1c53807](https://github.com/rudderlabs/rudder-server/commit/1c538076e0d07f051815cc8e5e5ed490f6fa6857))
* default webhook contract version to v2 ([#5659](https://github.com/rudderlabs/rudder-server/issues/5659)) ([7dbf5d8](https://github.com/rudderlabs/rudder-server/commit/7dbf5d86413555fcb6f64863c096139bb6401d38))
* **deps:** bump beatlabs/delete-old-branches-action from 0.0.10 to 0.0.11 ([#5620](https://github.com/rudderlabs/rudder-server/issues/5620)) ([451c593](https://github.com/rudderlabs/rudder-server/commit/451c5930474ce61f2b55119613bc1b34b805f392))
* **deps:** bump google.golang.org/api from 0.227.0 to 0.228.0 in the frequent group ([#5708](https://github.com/rudderlabs/rudder-server/issues/5708)) ([cbce33a](https://github.com/rudderlabs/rudder-server/commit/cbce33a4437f651d8e7e287b42286cef91bfe911))
* **deps:** bump the frequent group across 1 directory with 3 updates ([#5702](https://github.com/rudderlabs/rudder-server/issues/5702)) ([00a1bc5](https://github.com/rudderlabs/rudder-server/commit/00a1bc5d00f2a8656f85adcb1224f3f39883888f))
* **deps:** bump the go-deps group across 1 directory with 12 updates ([#5698](https://github.com/rudderlabs/rudder-server/issues/5698)) ([4c3e4ff](https://github.com/rudderlabs/rudder-server/commit/4c3e4ffdaec2f8d8766c26b9bbcee36419055edf))
* **deps:** bump the go-deps group with 2 updates ([#5701](https://github.com/rudderlabs/rudder-server/issues/5701)) ([27c71e6](https://github.com/rudderlabs/rudder-server/commit/27c71e61e5cdedaa61a42e2fae2b89088c24a767))
* **deps:** bump the go-deps group with 2 updates ([#5709](https://github.com/rudderlabs/rudder-server/issues/5709)) ([1335fa6](https://github.com/rudderlabs/rudder-server/commit/1335fa6fe52591ab133ee37bb5e8b8c24635c921))
* **deps:** bump the go-deps group with 2 updates ([#5719](https://github.com/rudderlabs/rudder-server/issues/5719)) ([d3ab3e6](https://github.com/rudderlabs/rudder-server/commit/d3ab3e6b5d67b6f8dd7c9c92061d262fcf279c1f))
* remove explicit schema synchronization in upload job ([#5672](https://github.com/rudderlabs/rudder-server/issues/5672)) ([462db8a](https://github.com/rudderlabs/rudder-server/commit/462db8a70e385a9a01ccacf679e32290b8499c8a))
* remove unused schema v1 code ([#5661](https://github.com/rudderlabs/rudder-server/issues/5661)) ([3290794](https://github.com/rudderlabs/rudder-server/commit/32907940c13508942dd3b7f950d72f4d50fab639))
* snowflake integrations tests to use keypair instead of password ([#5684](https://github.com/rudderlabs/rudder-server/issues/5684)) ([3ed7a11](https://github.com/rudderlabs/rudder-server/commit/3ed7a11ef3e39e5b90e19bbea67a4c479d8e4be7))

## [1.46.3](https://github.com/rudderlabs/rudder-server/compare/v1.46.2...v1.46.3) (2025-04-11)


### Bug Fixes

* handle consent management filtering per connection ([#5718](https://github.com/rudderlabs/rudder-server/issues/5718)) ([ef57ce6](https://github.com/rudderlabs/rudder-server/commit/ef57ce6064075ba1794cf642bf2e23d64b43c3cb))
* handling isBlank for nested and empty arrays ([#5714](https://github.com/rudderlabs/rudder-server/issues/5714)) ([670bee0](https://github.com/rudderlabs/rudder-server/commit/670bee06e95ff0eee06bb1963cf964cf617b06a2))
* warehouse transformations ordering while processing properties ([#5713](https://github.com/rudderlabs/rudder-server/issues/5713)) ([3298855](https://github.com/rudderlabs/rudder-server/commit/32988554d95cec34944fdf35ef15afeec35441f0))
* warehouse transformations valid timestamp formats and log file path ([#5707](https://github.com/rudderlabs/rudder-server/issues/5707)) ([8675302](https://github.com/rudderlabs/rudder-server/commit/86753022fd15ca86a8d1e3cea2a4e7e7bc8e3bc3))


### Miscellaneous

* fix webhook tests in release branch ([#5715](https://github.com/rudderlabs/rudder-server/issues/5715)) ([090942d](https://github.com/rudderlabs/rudder-server/commit/090942da168dd8637639adbbae476845530da32f))

## [1.46.2](https://github.com/rudderlabs/rudder-server/compare/v1.46.1...v1.46.2) (2025-04-07)


### Bug Fixes

* snowflake fetch schema privileges ([#5692](https://github.com/rudderlabs/rudder-server/issues/5692)) ([2ef6133](https://github.com/rudderlabs/rudder-server/commit/2ef61338ed2815bd71019db042ce334f83c20f51))
* warehouse transformations comparisions ([#5694](https://github.com/rudderlabs/rudder-server/issues/5694)) ([0539987](https://github.com/rudderlabs/rudder-server/commit/0539987f184e188d6ed920bc76429d6bb8bfe7b4))

## [1.46.1](https://github.com/rudderlabs/rudder-server/compare/v1.46.0...v1.46.1) (2025-04-03)


### Bug Fixes

* **router:** applying excessive read pressure to the database when jobs are being throttled ([#5685](https://github.com/rudderlabs/rudder-server/issues/5685)) ([58246cf](https://github.com/rudderlabs/rudder-server/commit/58246cfbd8ef20571f456f3bb45eefe69dbab8e5))

## [1.46.0](https://github.com/rudderlabs/rudder-server/compare/v1.45.0...v1.46.0) (2025-04-01)


### Features

* introduce workers per partition in processor ([#5607](https://github.com/rudderlabs/rudder-server/issues/5607)) ([46d61b0](https://github.com/rudderlabs/rudder-server/commit/46d61b06106eb0ef999d3eaa34286bb9bea64f10))
* move async batch router destinations to use OAuth v2 flow ([#5574](https://github.com/rudderlabs/rudder-server/issues/5574)) ([3e35b23](https://github.com/rudderlabs/rudder-server/commit/3e35b234ebd36a28926cade2b77134894db34428))
* option for disabling view creation for bigquery ([#5630](https://github.com/rudderlabs/rudder-server/issues/5630)) ([c804547](https://github.com/rudderlabs/rudder-server/commit/c8045476b88fc2ee096e30f732a078423a312cf2))
* **processor:** break down transformations step ([#5639](https://github.com/rudderlabs/rudder-server/issues/5639)) ([379fcbd](https://github.com/rudderlabs/rudder-server/commit/379fcbd9f9d22366dc067088608069df9685dd2e))
* **processor:** count pending events without blocking ([#5605](https://github.com/rudderlabs/rudder-server/issues/5605)) ([a41c63d](https://github.com/rudderlabs/rudder-server/commit/a41c63db2ec4c2032a29901a13e26be9bfc42248))


### Bug Fixes

* compilation error in events_test.go ([#5671](https://github.com/rudderlabs/rudder-server/issues/5671)) ([e3ead37](https://github.com/rudderlabs/rudder-server/commit/e3ead3766594adfe75cea9e0643cd5c1cd9f8d40))
* increased archival table count alert firing after starting using dslimit ([#5649](https://github.com/rudderlabs/rudder-server/issues/5649)) ([ff799d4](https://github.com/rudderlabs/rudder-server/commit/ff799d4c5222e69a5b3dced38f2499b418866172))
* remove the noisy combination for version deprecation detection ([#5629](https://github.com/rudderlabs/rudder-server/issues/5629)) ([4516a40](https://github.com/rudderlabs/rudder-server/commit/4516a40cd96592aedf1eb41964eff23800773f09))
* sonnet panic while unmarshalling float64 types ([#5616](https://github.com/rudderlabs/rudder-server/issues/5616)) ([c1236e4](https://github.com/rudderlabs/rudder-server/commit/c1236e44ab6756b1550feaba2ff887bc65321430))
* warehouse transformations for data_warehouse json paths ([#5653](https://github.com/rudderlabs/rudder-server/issues/5653)) ([2bbe140](https://github.com/rudderlabs/rudder-server/commit/2bbe140adcc5464f7e9af88b66fde592f1fc94fd))
* warehouse transformations for mandatory fields ([#5658](https://github.com/rudderlabs/rudder-server/issues/5658)) ([5019422](https://github.com/rudderlabs/rudder-server/commit/501942241596a5909fbd267ca21903697a55a6d4))
* warehouse transformations for tracking plans ([#5662](https://github.com/rudderlabs/rudder-server/issues/5662)) ([3692063](https://github.com/rudderlabs/rudder-server/commit/369206379dc78e8235e172ea28f9e5a788f37483))


### Miscellaneous

* add limiter to pretransform ([#5622](https://github.com/rudderlabs/rudder-server/issues/5622)) ([57ba242](https://github.com/rudderlabs/rudder-server/commit/57ba2429c3bb32d97167f02fbe98eef23a8a7d4a))
* badger configuration tuning ([#5634](https://github.com/rudderlabs/rudder-server/issues/5634)) ([1936b98](https://github.com/rudderlabs/rudder-server/commit/1936b983ba1c6c9e663951cdf919b9be42af18ff))
* bump sqlconnect-go to 1.18.1 ([#5635](https://github.com/rudderlabs/rudder-server/issues/5635)) ([f4d78bf](https://github.com/rudderlabs/rudder-server/commit/f4d78bf82b2f0ea1fb8d463d47814cd3a3c28b14))
* dedup service improvements ([#5602](https://github.com/rudderlabs/rudder-server/issues/5602)) ([2e7497e](https://github.com/rudderlabs/rudder-server/commit/2e7497e5d6c618c7c577eb9561ec80d712232e27))
* **deps:** bump docker/login-action from 3.3.0 to 3.4.0 ([#5604](https://github.com/rudderlabs/rudder-server/issues/5604)) ([7e5cea3](https://github.com/rudderlabs/rudder-server/commit/7e5cea3ba5795369e70fe688bce3c5fc44e23dc9))
* **deps:** bump github.com/golang-jwt/jwt/v5 from 5.2.1 to 5.2.2 in the go_modules group ([#5643](https://github.com/rudderlabs/rudder-server/issues/5643)) ([4510413](https://github.com/rudderlabs/rudder-server/commit/45104130ac5ffc9b4f12431c8c8152f6e67f9261))
* **deps:** bump golangci/golangci-lint-action from 6 to 7 ([#5641](https://github.com/rudderlabs/rudder-server/issues/5641)) ([1110b6a](https://github.com/rudderlabs/rudder-server/commit/1110b6a6f327eb78703296e2c15b3d9e276f5ae5))
* **deps:** bump the go-deps group across 1 directory with 5 updates ([#5633](https://github.com/rudderlabs/rudder-server/issues/5633)) ([a5a8978](https://github.com/rudderlabs/rudder-server/commit/a5a8978e5024e324fc1362b25d3ae3847af5ec42))
* **deps:** bump the go-deps group across 1 directory with 5 updates ([#5642](https://github.com/rudderlabs/rudder-server/issues/5642)) ([89070bd](https://github.com/rudderlabs/rudder-server/commit/89070bd6b355cbb9f229725219f895d015e65934))
* increase max idle connections per host for kinesis ([#5652](https://github.com/rudderlabs/rudder-server/issues/5652)) ([6fd8e7c](https://github.com/rudderlabs/rudder-server/commit/6fd8e7cc5fa2b17dad7125d89c46c0e3f5f6cc44))
* migrate sample event column to text for reporting ([#5503](https://github.com/rudderlabs/rudder-server/issues/5503)) ([7d6cbf9](https://github.com/rudderlabs/rudder-server/commit/7d6cbf9771155c82a2fa6feaae82b4bd2c7cbb16))
* optimise schema generation function ([#5597](https://github.com/rudderlabs/rudder-server/issues/5597)) ([f1818d0](https://github.com/rudderlabs/rudder-server/commit/f1818d08a2ac97a47c52b9edbc79ff9ff42a2c87))
* recover from badgerdb panic ([#5678](https://github.com/rudderlabs/rudder-server/issues/5678)) ([9a47bbd](https://github.com/rudderlabs/rudder-server/commit/9a47bbd90679bee8710507e760eea63e28c6f4c7))
* remove transformations v2 flag ([#5650](https://github.com/rudderlabs/rudder-server/issues/5650)) ([3182f9a](https://github.com/rudderlabs/rudder-server/commit/3182f9ad1599e447ef980ff11430205175a1ede4))
* sync release v1.45.0 to main branch ([#5617](https://github.com/rudderlabs/rudder-server/issues/5617)) ([3669407](https://github.com/rudderlabs/rudder-server/commit/3669407a37f6aa8ea5309d47a1dde73f471bec6f))
* use rss for calculating used memory in adaptive payload limiter ([#5656](https://github.com/rudderlabs/rudder-server/issues/5656)) ([63ff163](https://github.com/rudderlabs/rudder-server/commit/63ff16326bac892a0cfcb10b8882e50b8ad318ee))
* use sonnet as the default json library ([#5657](https://github.com/rudderlabs/rudder-server/issues/5657)) ([4c6e5e0](https://github.com/rudderlabs/rudder-server/commit/4c6e5e0c30296d520592fd120737c33559674adc))
* version deprecation detection avoid regex ([#5625](https://github.com/rudderlabs/rudder-server/issues/5625)) ([0d0e7dd](https://github.com/rudderlabs/rudder-server/commit/0d0e7dd251fc8c0e124d1b05e2a99fbcc8316f99))
* version deprecation detection logic ([#5644](https://github.com/rudderlabs/rudder-server/issues/5644)) ([345162a](https://github.com/rudderlabs/rudder-server/commit/345162a284e424afec2959773adeab5d2a328fc3))

## [1.45.3](https://github.com/rudderlabs/rudder-server/compare/v1.45.2...v1.45.3) (2025-03-26)


### Miscellaneous

* version deprecation detection logic ([#5644](https://github.com/rudderlabs/rudder-server/issues/5644)) ([9c09c94](https://github.com/rudderlabs/rudder-server/commit/9c09c94e95a80221e1ad685ec6c54180b24b885e))

## [1.45.2](https://github.com/rudderlabs/rudder-server/compare/v1.45.1...v1.45.2) (2025-03-20)


### Miscellaneous

* version deprecation detection avoid regex ([#5625](https://github.com/rudderlabs/rudder-server/issues/5625)) ([f5c4785](https://github.com/rudderlabs/rudder-server/commit/f5c478531d2538fff34598fb83657c7c1fc29d6e))

## [1.45.1](https://github.com/rudderlabs/rudder-server/compare/v1.45.0...v1.45.1) (2025-03-19)


### Bug Fixes

* sonnet panic while unmarshalling float64 types ([#5616](https://github.com/rudderlabs/rudder-server/issues/5616)) ([1b94c95](https://github.com/rudderlabs/rudder-server/commit/1b94c95fc674699bdfa32676c6fbe32d329ee3f0))

## [1.45.0](https://github.com/rudderlabs/rudder-server/compare/v1.44.0...v1.45.0) (2025-03-18)


### Bug Fixes

* group jobs by dest id to transformer from router ([#5598](https://github.com/rudderlabs/rudder-server/issues/5598)) ([6f58ad5](https://github.com/rudderlabs/rudder-server/commit/6f58ad592dc2f576c6cb3ae054757a6fc68dd161))
* **jobsdb:** cache not getting updating after 10 consecutive uncommitted transactions ([#5585](https://github.com/rudderlabs/rudder-server/issues/5585)) ([b1901c7](https://github.com/rudderlabs/rudder-server/commit/b1901c7f83b7ff9f00af2b62e1f1cfb6563259b2))
* **jobsdb:** clearDB option fails with error ([#5570](https://github.com/rudderlabs/rudder-server/issues/5570)) ([37de858](https://github.com/rudderlabs/rudder-server/commit/37de8580acecc53a4bab205e702691360b021209))
* **jobsdb:** clearDB option fails with error ([#5570](https://github.com/rudderlabs/rudder-server/issues/5570)) ([f3f6156](https://github.com/rudderlabs/rudder-server/commit/f3f615610c1cdbde2cde20f6008b2869d2abab47))
* race condition in dedup service causing panic ([#5606](https://github.com/rudderlabs/rudder-server/issues/5606)) ([db466d5](https://github.com/rudderlabs/rudder-server/commit/db466d597bc2e5e4a7799bc76d6a0dacfbb8865b))
* warehouse transformations for empty array and map ([#5603](https://github.com/rudderlabs/rudder-server/issues/5603)) ([456a62c](https://github.com/rudderlabs/rudder-server/commit/456a62cd596b4c68ddcd57291123cb831599ec60))


### Miscellaneous

* [Snyk] Security upgrade alpine from 3.21.0 to 3.21.3 ([#5534](https://github.com/rudderlabs/rudder-server/issues/5534)) ([2172462](https://github.com/rudderlabs/rudder-server/commit/21724621ef0061aba9a90687d3c58e41a98533e3))
* add columns in snowflake using IF NOT EXISTS ([#5581](https://github.com/rudderlabs/rudder-server/issues/5581)) ([37de858](https://github.com/rudderlabs/rudder-server/commit/37de8580acecc53a4bab205e702691360b021209))
* add columns in snowflake using IF NOT EXISTS ([#5581](https://github.com/rudderlabs/rudder-server/issues/5581)) ([ff6e02e](https://github.com/rudderlabs/rudder-server/commit/ff6e02e7fde39e4309c4496bdfcc4de210ae746d))
* add pattern based matching for version deprecation errors ([#5558](https://github.com/rudderlabs/rudder-server/issues/5558)) ([37de858](https://github.com/rudderlabs/rudder-server/commit/37de8580acecc53a4bab205e702691360b021209))
* change release to 1.45.0 ([b508bf0](https://github.com/rudderlabs/rudder-server/commit/b508bf0c2d05d66b251e3ff682dbd13bf0d31243))
* change release to 1.45.0 ([#5610](https://github.com/rudderlabs/rudder-server/issues/5610)) ([1fca839](https://github.com/rudderlabs/rudder-server/commit/1fca839521bcb0d28f606052f76fde3e9fd8dc6c))
* cpu performance improvements ([#5591](https://github.com/rudderlabs/rudder-server/issues/5591)) ([37de858](https://github.com/rudderlabs/rudder-server/commit/37de8580acecc53a4bab205e702691360b021209))
* cpu performance improvements ([#5591](https://github.com/rudderlabs/rudder-server/issues/5591)) ([404af70](https://github.com/rudderlabs/rudder-server/commit/404af701595a7d4aeab6e0d76dfd161b95f74780))
* **deps:** bump the frequent group across 1 directory with 3 updates ([#5586](https://github.com/rudderlabs/rudder-server/issues/5586)) ([e802ed3](https://github.com/rudderlabs/rudder-server/commit/e802ed3a29dc6394f58e69578681f4c0dba07bb5))
* **deps:** bump the go-deps group across 1 directory with 15 updates ([#5601](https://github.com/rudderlabs/rudder-server/issues/5601)) ([53965c5](https://github.com/rudderlabs/rudder-server/commit/53965c599beec5834ad61d345b62d9d9a9965c69))
* **jobsdb:** add metrics for job and payload throughput ([#5568](https://github.com/rudderlabs/rudder-server/issues/5568)) ([37de858](https://github.com/rudderlabs/rudder-server/commit/37de8580acecc53a4bab205e702691360b021209))
* **jobsdb:** add metrics for job and payload throughput ([#5568](https://github.com/rudderlabs/rudder-server/issues/5568)) ([6acc27a](https://github.com/rudderlabs/rudder-server/commit/6acc27af1942571f910d194b5c50acd2de9ffb35))
* **jobsdb:** benchmarking scenarios ([#5571](https://github.com/rudderlabs/rudder-server/issues/5571)) ([37de858](https://github.com/rudderlabs/rudder-server/commit/37de8580acecc53a4bab205e702691360b021209))
* **jobsdb:** benchmarking scenarios ([#5571](https://github.com/rudderlabs/rudder-server/issues/5571)) ([1e65912](https://github.com/rudderlabs/rudder-server/commit/1e659125d84c3759c4f1ff64eed15839c395d288))
* **jobsdb:** finer granularity metrics when querying jobs ([#5582](https://github.com/rudderlabs/rudder-server/issues/5582)) ([37de858](https://github.com/rudderlabs/rudder-server/commit/37de8580acecc53a4bab205e702691360b021209))
* **jobsdb:** finer granularity metrics when querying jobs ([#5582](https://github.com/rudderlabs/rudder-server/issues/5582)) ([43f1015](https://github.com/rudderlabs/rudder-server/commit/43f10159717626b688d771da7a7e7f24f266d8fb))
* **jobsdb:** improve checkValidJobState performance ([#5590](https://github.com/rudderlabs/rudder-server/issues/5590)) ([37de858](https://github.com/rudderlabs/rudder-server/commit/37de8580acecc53a4bab205e702691360b021209))
* **jobsdb:** improve checkValidJobState performance ([#5590](https://github.com/rudderlabs/rudder-server/issues/5590)) ([d9c1231](https://github.com/rudderlabs/rudder-server/commit/d9c12311c0b4243a13fa50e5f26316feba19cd93))
* **jobsdb:** leaf invalidations should be logged at debug level ([#5589](https://github.com/rudderlabs/rudder-server/issues/5589)) ([37de858](https://github.com/rudderlabs/rudder-server/commit/37de8580acecc53a4bab205e702691360b021209))
* **jobsdb:** leaf invalidations should be logged at debug level ([#5589](https://github.com/rudderlabs/rudder-server/issues/5589)) ([7d66042](https://github.com/rudderlabs/rudder-server/commit/7d6604289f18c2780fcaf13eafe90ddd3e8a89a7))
* **jobsdb:** optimize job status table indexes ([#5584](https://github.com/rudderlabs/rudder-server/issues/5584)) ([37de858](https://github.com/rudderlabs/rudder-server/commit/37de8580acecc53a4bab205e702691360b021209))
* **jobsdb:** optimize job status table indexes ([#5584](https://github.com/rudderlabs/rudder-server/issues/5584)) ([b52d8a9](https://github.com/rudderlabs/rudder-server/commit/b52d8a91a56b7e81095638b96a02ba21ab1d9180))
* optimise drain function ([#5596](https://github.com/rudderlabs/rudder-server/issues/5596)) ([3357429](https://github.com/rudderlabs/rudder-server/commit/33574291523296f4c28b7c7a35bd477a83de51ea))
* **router:** finding worker slots efficiently ([#5593](https://github.com/rudderlabs/rudder-server/issues/5593)) ([37de858](https://github.com/rudderlabs/rudder-server/commit/37de8580acecc53a4bab205e702691360b021209))
* **router:** finding worker slots efficiently ([#5593](https://github.com/rudderlabs/rudder-server/issues/5593)) ([b1cc1f4](https://github.com/rudderlabs/rudder-server/commit/b1cc1f4abdc26d02260b7f74b7ba0656b8ab9fc4))
* **router:** remove validation for post parameters ([#5592](https://github.com/rudderlabs/rudder-server/issues/5592)) ([37de858](https://github.com/rudderlabs/rudder-server/commit/37de8580acecc53a4bab205e702691360b021209))
* **router:** remove validation for post parameters ([#5592](https://github.com/rudderlabs/rudder-server/issues/5592)) ([ff55671](https://github.com/rudderlabs/rudder-server/commit/ff55671d03ffcf38fa15fbd56569080f82150148))
* warehouse transformer benchmarking tool ([#5583](https://github.com/rudderlabs/rudder-server/issues/5583)) ([37de858](https://github.com/rudderlabs/rudder-server/commit/37de8580acecc53a4bab205e702691360b021209))
* warehouse transformer benchmarking tool ([#5583](https://github.com/rudderlabs/rudder-server/issues/5583)) ([35f590b](https://github.com/rudderlabs/rudder-server/commit/35f590b86ccc0f3f6b61c8327b9f2fe6faba22b1))
* warehouse transformer optimizations for concurrency ([#5588](https://github.com/rudderlabs/rudder-server/issues/5588)) ([37de858](https://github.com/rudderlabs/rudder-server/commit/37de8580acecc53a4bab205e702691360b021209))
* warehouse transformer optimizations for concurrency ([#5588](https://github.com/rudderlabs/rudder-server/issues/5588)) ([c234fad](https://github.com/rudderlabs/rudder-server/commit/c234fad4cc87ac40e72f29db29039e828062f1f2))

## [1.44.0](https://github.com/rudderlabs/rudder-server/compare/v1.43.0...v1.44.0) (2025-03-03)


### Features

* add OAuth authentication support for Databricks destination ([#5554](https://github.com/rudderlabs/rudder-server/issues/5554)) ([67775ab](https://github.com/rudderlabs/rudder-server/commit/67775aba3680f95a3888cf8ecfca1000f48e7d27))
* gRPC API to expire the warehouse schema of a destination ([#5508](https://github.com/rudderlabs/rudder-server/issues/5508)) ([f365c7c](https://github.com/rudderlabs/rudder-server/commit/f365c7c12b7c4a9c5e8abef296db7483ae496fc3))
* increase shm size for postgres in docker compose ([#5541](https://github.com/rudderlabs/rudder-server/issues/5541)) ([58e5a17](https://github.com/rudderlabs/rudder-server/commit/58e5a17bd1a2b5f4e5daa79c4449d68d8e1aaac5))
* isolate server ut communication ([#5430](https://github.com/rudderlabs/rudder-server/issues/5430)) ([63505f6](https://github.com/rudderlabs/rudder-server/commit/63505f63b2130a444e92cccf22a5d48aa489c30c))
* make json library configurable and introduce sonnet as an option ([#5513](https://github.com/rudderlabs/rudder-server/issues/5513)) ([f3e5d1a](https://github.com/rudderlabs/rudder-server/commit/f3e5d1a820939f2ac4ccbb202d5b48537d4390d6))


### Bug Fixes

* error handling for async destinations ([#5542](https://github.com/rudderlabs/rudder-server/issues/5542)) ([5e63145](https://github.com/rudderlabs/rudder-server/commit/5e63145bf32a9beba96021766c2a471b4a02e509))
* handle schema change for unsafe quotes ([#5519](https://github.com/rudderlabs/rudder-server/issues/5519)) ([4527b82](https://github.com/rudderlabs/rudder-server/commit/4527b82ab9eeca6fe130a77be268c290d681424b))
* refreshing of datalake expired schemas causing inifinite loop ([#5530](https://github.com/rudderlabs/rudder-server/issues/5530)) ([0f11362](https://github.com/rudderlabs/rudder-server/commit/0f113623703ecb4ffcfa36dd6c28a002d83f7188))
* retry sending reporting metrics for 4xx status code ([#5537](https://github.com/rudderlabs/rudder-server/issues/5537)) ([2cbda67](https://github.com/rudderlabs/rudder-server/commit/2cbda676c80ef4b05b7bae9f8e389673d05f91cb))
* snowpipe backoff missing for validation error ([#5504](https://github.com/rudderlabs/rudder-server/issues/5504)) ([e889a4f](https://github.com/rudderlabs/rudder-server/commit/e889a4f85b5d9eee2524182bfaa95071e5ad4904))
* unmarshaller json configuration not respected ([#5526](https://github.com/rudderlabs/rudder-server/issues/5526)) ([9f8d6ad](https://github.com/rudderlabs/rudder-server/commit/9f8d6adad0b61315d768db52f20c339a4dc34a30))


### Miscellaneous

* add stats for warehouse process API ([#5543](https://github.com/rudderlabs/rudder-server/issues/5543)) ([80890cf](https://github.com/rudderlabs/rudder-server/commit/80890cf78ec12c486d12ae4eea846daf64d66924))
* additional logs for schema fetching and deltalake ([#5551](https://github.com/rudderlabs/rudder-server/issues/5551)) ([49b5238](https://github.com/rudderlabs/rudder-server/commit/49b5238c85748c7e0be7d13d7b4213bf4f41f73a))
* **deps:** bump github.com/docker/docker from 27.5.1+incompatible to 28.0.0+incompatible ([#5536](https://github.com/rudderlabs/rudder-server/issues/5536)) ([277ec25](https://github.com/rudderlabs/rudder-server/commit/277ec2562646a2f3b88a34d8e260134b740c2d93))
* **deps:** bump github.com/go-jose/go-jose/v4 from 4.0.4 to 4.0.5 in the go_modules group ([#5544](https://github.com/rudderlabs/rudder-server/issues/5544)) ([adfb33c](https://github.com/rudderlabs/rudder-server/commit/adfb33c7d88fbd5d855cd447d9ce81570fe09553))
* **deps:** bump the go-deps group across 1 directory with 2 updates ([#5531](https://github.com/rudderlabs/rudder-server/issues/5531)) ([98abb11](https://github.com/rudderlabs/rudder-server/commit/98abb1101c8af22f800d2dcfc7eb653922a7d84d))
* **deps:** bump the go-deps group across 1 directory with 2 updates ([#5553](https://github.com/rudderlabs/rudder-server/issues/5553)) ([99167ca](https://github.com/rudderlabs/rudder-server/commit/99167ca58d4f65a0090d224cdf9c7b2daec4fd7c))
* **deps:** bump the go-deps group with 2 updates ([#5540](https://github.com/rudderlabs/rudder-server/issues/5540)) ([63ae5ac](https://github.com/rudderlabs/rudder-server/commit/63ae5acc2328908f198f42929ba6e548408b2f79))
* drop unused columns ([#5546](https://github.com/rudderlabs/rudder-server/issues/5546)) ([9acd978](https://github.com/rudderlabs/rudder-server/commit/9acd978344aa69d2b3c98932778b36ff03d666a1))
* mssql and azure synapse cleanup and enable integration tests ([#5556](https://github.com/rudderlabs/rudder-server/issues/5556)) ([a1b19ba](https://github.com/rudderlabs/rudder-server/commit/a1b19ba0df7059d55ae3ada4ef13c6faa00d6f82))
* skip previously failed tables ([#5533](https://github.com/rudderlabs/rudder-server/issues/5533)) ([08e2936](https://github.com/rudderlabs/rudder-server/commit/08e2936a5304ce19ea5933927c5f2ded85828d07))
* update event delivery time buckets ([#5548](https://github.com/rudderlabs/rudder-server/issues/5548)) ([85b457a](https://github.com/rudderlabs/rudder-server/commit/85b457af9d4c6ad71bdcd21dab9922ab84ae78c2))
* varchar handling for mssql and azure synapse ([#5557](https://github.com/rudderlabs/rudder-server/issues/5557)) ([4309aa9](https://github.com/rudderlabs/rudder-server/commit/4309aa9f04abddfc06765b0e636abe6b59f1efe1))

## [1.43.1](https://github.com/rudderlabs/rudder-server/compare/v1.43.0...v1.43.1) (2025-02-26)


### Miscellaneous

* update event delivery time buckets ([#5548](https://github.com/rudderlabs/rudder-server/issues/5548)) ([2f801ce](https://github.com/rudderlabs/rudder-server/commit/2f801ce4230854a0862da91f32cd2b0f899b04ff))

## [1.43.0](https://github.com/rudderlabs/rudder-server/compare/v1.42.0...v1.43.0) (2025-02-18)


### Features

* add a new implementation of schema with ttl ([#5462](https://github.com/rudderlabs/rudder-server/issues/5462)) ([c708863](https://github.com/rudderlabs/rudder-server/commit/c70886361e373225e7800520a2edacdf57956459))
* implement snowpipe destination config validation ([#5472](https://github.com/rudderlabs/rudder-server/issues/5472)) ([a3810fc](https://github.com/rudderlabs/rudder-server/commit/a3810fcfab00a29df3e8ef9c71e7640c84ee9bce))
* introduce router transformer metrics for cost attribution ([#5511](https://github.com/rudderlabs/rudder-server/issues/5511)) ([a8b3a00](https://github.com/rudderlabs/rudder-server/commit/a8b3a007c1241883c932a70c1046b035512f1e6b))
* introduce transformer metrics for cost attribution ([#5505](https://github.com/rudderlabs/rudder-server/issues/5505)) ([90d1f24](https://github.com/rudderlabs/rudder-server/commit/90d1f2423b3c07cbc009af1ca784c8355bb8e683))
* sync latency metrics api ([#5500](https://github.com/rudderlabs/rudder-server/issues/5500)) ([b35a657](https://github.com/rudderlabs/rudder-server/commit/b35a65754d89f3723f53f6cbc628b459e3d7552f))
* updated validation check for microsoftClickId in bingads_offline_conversions async destination ([#5514](https://github.com/rudderlabs/rudder-server/issues/5514)) ([6468c42](https://github.com/rudderlabs/rudder-server/commit/6468c42dd3a511d451304b48f32408c40480d546))


### Bug Fixes

* async framework destination live events ([#5480](https://github.com/rudderlabs/rudder-server/issues/5480)) ([4938a25](https://github.com/rudderlabs/rudder-server/commit/4938a255c2f021ee447b67b01c6d4146067d3b06))
* databricks columns to add becomes empty after filtering ([#5494](https://github.com/rudderlabs/rudder-server/issues/5494)) ([4854220](https://github.com/rudderlabs/rudder-server/commit/4854220d69f1627cf90cceb84809647b512c3ad4))
* deltalake syncs failing for columns with unhandled data type ([#5467](https://github.com/rudderlabs/rudder-server/issues/5467)) ([28d6072](https://github.com/rudderlabs/rudder-server/commit/28d60720e510dc0f1602dc8bfddec988c2a2664b))
* security vulnerabilities ([#5481](https://github.com/rudderlabs/rudder-server/issues/5481)) ([d89b8cc](https://github.com/rudderlabs/rudder-server/commit/d89b8cc1c398f1ca59f8c1b6931fa76ac1e0e098))
* snowpipe streaming error enrichment for failed events ([#5479](https://github.com/rudderlabs/rudder-server/issues/5479)) ([737a42a](https://github.com/rudderlabs/rudder-server/commit/737a42abcf56f79c40dc0e1be9989b6f9789939a))
* warehouse transformations SourceDefinitionType as empty ([#5510](https://github.com/rudderlabs/rudder-server/issues/5510)) ([15faf6b](https://github.com/rudderlabs/rudder-server/commit/15faf6be61d014ea5c2629d2855d84ad8ac18b16))


### Miscellaneous

* **deps:** bump google.golang.org/protobuf from 1.36.4 to 1.36.5 in the go-deps group ([#5489](https://github.com/rudderlabs/rudder-server/issues/5489)) ([e0b64f8](https://github.com/rudderlabs/rudder-server/commit/e0b64f815557061fa009d4badee6cde70b18494c))
* **deps:** bump the go-deps group across 1 directory with 14 updates ([#5478](https://github.com/rudderlabs/rudder-server/issues/5478)) ([1ab22b0](https://github.com/rudderlabs/rudder-server/commit/1ab22b000f41a22dc6073f6423dc7d43a1812461))
* fix gateway metrics ([#5483](https://github.com/rudderlabs/rudder-server/issues/5483)) ([4938a25](https://github.com/rudderlabs/rudder-server/commit/4938a255c2f021ee447b67b01c6d4146067d3b06))
* generateTransformationMessage is its own concurrent step ([#5449](https://github.com/rudderlabs/rudder-server/issues/5449)) ([734e759](https://github.com/rudderlabs/rudder-server/commit/734e7594c19498a1bc498bb52f4394ef985edf0f))
* integrate build-scan-push-action to scan docker images ([#5464](https://github.com/rudderlabs/rudder-server/issues/5464)) ([e9579b8](https://github.com/rudderlabs/rudder-server/commit/e9579b8987bcb2d7e40d8fc7c4cff27f6fc22750))
* make cslb configurable ([#5451](https://github.com/rudderlabs/rudder-server/issues/5451)) ([4938a25](https://github.com/rudderlabs/rudder-server/commit/4938a255c2f021ee447b67b01c6d4146067d3b06))
* migration to drop unused wh_schema_versions table ([#5469](https://github.com/rudderlabs/rudder-server/issues/5469)) ([28d6072](https://github.com/rudderlabs/rudder-server/commit/28d60720e510dc0f1602dc8bfddec988c2a2664b))
* sanitise sample event payload and sample response before inserting in reports table ([#5493](https://github.com/rudderlabs/rudder-server/issues/5493)) ([9ec7552](https://github.com/rudderlabs/rudder-server/commit/9ec75528114a846e8402861b7fb521b613eb7ff2))
* sync release v1.42.1 to main branch ([#5477](https://github.com/rudderlabs/rudder-server/issues/5477)) ([ad74333](https://github.com/rudderlabs/rudder-server/commit/ad74333f77d7d430a6e2180292219fcb5bd7bcba))
* track event name post user transformation for reporting ([#5501](https://github.com/rudderlabs/rudder-server/issues/5501)) ([7fcdc47](https://github.com/rudderlabs/rudder-server/commit/7fcdc47ef4902cc0d95b21e1e1a1340adbe83158))

## [1.42.5](https://github.com/rudderlabs/rudder-server/compare/v1.42.4...v1.42.5) (2025-02-13)


### Miscellaneous

* sanitise sample event payload and sample response before inserting in reports table ([#5493](https://github.com/rudderlabs/rudder-server/issues/5493)) ([a7e2873](https://github.com/rudderlabs/rudder-server/commit/a7e2873f0bb5ced1e4ba6d1a16666f5d46399b2f))

## [1.42.4](https://github.com/rudderlabs/rudder-server/compare/v1.42.3...v1.42.4) (2025-02-10)


### Bug Fixes

* databricks columns to add becomes empty after filtering ([#5494](https://github.com/rudderlabs/rudder-server/issues/5494)) ([462aeef](https://github.com/rudderlabs/rudder-server/commit/462aeef76866dc86b391bd52634899082a7cc7db))

## [1.42.3](https://github.com/rudderlabs/rudder-server/compare/v1.42.2...v1.42.3) (2025-02-10)


### Bug Fixes

* async framework destination live events ([#5480](https://github.com/rudderlabs/rudder-server/issues/5480)) ([40d9c7d](https://github.com/rudderlabs/rudder-server/commit/40d9c7d449ceae6c9393cefbf49993a3207f6cb6))


### Miscellaneous

* fix gateway metrics ([#5483](https://github.com/rudderlabs/rudder-server/issues/5483)) ([77b7d02](https://github.com/rudderlabs/rudder-server/commit/77b7d025fa9a4d22fbad5851b6efd14a9e973d5d))
* make cslb configurable ([#5451](https://github.com/rudderlabs/rudder-server/issues/5451)) ([54820a4](https://github.com/rudderlabs/rudder-server/commit/54820a4086f63a53e899f6950689087c323866c0))

## [1.42.2](https://github.com/rudderlabs/rudder-server/compare/v1.42.1...v1.42.2) (2025-02-06)


### Bug Fixes

* snowpipe streaming error enrichment for failed events ([#5479](https://github.com/rudderlabs/rudder-server/issues/5479)) ([9bf77b4](https://github.com/rudderlabs/rudder-server/commit/9bf77b451b42cb5a1756ea76d20a0b3840368a3c))

## [1.42.1](https://github.com/rudderlabs/rudder-server/compare/v1.42.0...v1.42.1) (2025-02-05)


### Bug Fixes

* deltalake syncs failing for columns with unhandled data type ([#5467](https://github.com/rudderlabs/rudder-server/issues/5467)) ([#5475](https://github.com/rudderlabs/rudder-server/issues/5475)) ([c1199ce](https://github.com/rudderlabs/rudder-server/commit/c1199ce494341eb52e38e796281eac95228b0e24))

## [1.42.0](https://github.com/rudderlabs/rudder-server/compare/v1.41.0...v1.42.0) (2025-02-04)


### Features

* bq load using folder ([#5445](https://github.com/rudderlabs/rudder-server/issues/5445)) ([9c733be](https://github.com/rudderlabs/rudder-server/commit/9c733bedd685b7b5689375d7cb00332e8d3d0397))
* delete staging and load files from object storage post successful sync ([#5428](https://github.com/rudderlabs/rudder-server/issues/5428)) ([134fbc0](https://github.com/rudderlabs/rudder-server/commit/134fbc008df645a29ecea3cc734913d980cd220d))
* implement object storage delete validations for warehouse destinations ([#5456](https://github.com/rudderlabs/rudder-server/issues/5456)) ([06e99fa](https://github.com/rudderlabs/rudder-server/commit/06e99fa8cc786347fed0dffa102d107ab8e66d1e))
* rs load using folder ([#5450](https://github.com/rudderlabs/rudder-server/issues/5450)) ([66139a2](https://github.com/rudderlabs/rudder-server/commit/66139a269dde71699e140ebe52c8352c00df0123))
* warehouse transformer ([#5205](https://github.com/rudderlabs/rudder-server/issues/5205)) ([3db39a1](https://github.com/rudderlabs/rudder-server/commit/3db39a1b7e40cda8ccbedccd6fb0edb1bd561c81))


### Bug Fixes

* report modification in reporting during event sampling ([#5454](https://github.com/rudderlabs/rudder-server/issues/5454)) ([93f30e1](https://github.com/rudderlabs/rudder-server/commit/93f30e18088bd16199d7856f096c74f02a9df19d))


### Miscellaneous

* add custom bucket for throttling metric ([#5461](https://github.com/rudderlabs/rudder-server/issues/5461)) ([e472c28](https://github.com/rudderlabs/rudder-server/commit/e472c28c38527eb27945caa22b9efa92de51220d))
* remove parallel scan flag in processor ([#5448](https://github.com/rudderlabs/rudder-server/issues/5448)) ([71efda1](https://github.com/rudderlabs/rudder-server/commit/71efda1c1ef080bfb553249512c9e2ceaeeaea18))
* sync release v1.41.0 to main branch ([#5446](https://github.com/rudderlabs/rudder-server/issues/5446)) ([aaae529](https://github.com/rudderlabs/rudder-server/commit/aaae52977caea271dc764690989278ce1baf416e))

## [1.41.0](https://github.com/rudderlabs/rudder-server/compare/v1.40.0...v1.41.0) (2025-01-20)


### Features

* implement backoff for snowpipe streaming authorization errors ([#5399](https://github.com/rudderlabs/rudder-server/issues/5399)) ([4be15cb](https://github.com/rudderlabs/rudder-server/commit/4be15cb1bcb59daf91638f1e2a4f8471822c705d))
* remove unnecessary fields from UT payload ([#5422](https://github.com/rudderlabs/rudder-server/issues/5422)) ([441f765](https://github.com/rudderlabs/rudder-server/commit/441f7658ee8181ccbe87479df672bf0375a9ade9))
* webhook v2 spec upgrade ([#5224](https://github.com/rudderlabs/rudder-server/issues/5224)) ([92ba9ce](https://github.com/rudderlabs/rudder-server/commit/92ba9ce2af58ed9f1b0f297799436682403697f5))


### Bug Fixes

* add missing statuscode for poll call, update error string ([#5404](https://github.com/rudderlabs/rudder-server/issues/5404)) ([ef1e202](https://github.com/rudderlabs/rudder-server/commit/ef1e2028fba59e99dee97bc31b320f5956f5d09c))
* databricks external location ([#5429](https://github.com/rudderlabs/rudder-server/issues/5429)) ([ce9bd79](https://github.com/rudderlabs/rudder-server/commit/ce9bd79017a7f06a13e8bc81f852c80210807d5b))
* invalid error response handling during oauth refresh flow ([#5401](https://github.com/rudderlabs/rudder-server/issues/5401)) ([6c67e4a](https://github.com/rudderlabs/rudder-server/commit/6c67e4a4034e46aaab6ade1051f682e81ef07f2e))
* warehouse router tracker ([#5407](https://github.com/rudderlabs/rudder-server/issues/5407)) ([ce9bd79](https://github.com/rudderlabs/rudder-server/commit/ce9bd79017a7f06a13e8bc81f852c80210807d5b))
* warehouse router tracker ([#5407](https://github.com/rudderlabs/rudder-server/issues/5407)) ([ddf04ff](https://github.com/rudderlabs/rudder-server/commit/ddf04ffb010a62bd001abe654fc8fcdb4715cbdd))
* wrong terminal counts calculated during migration check ([#5400](https://github.com/rudderlabs/rudder-server/issues/5400)) ([2541b1c](https://github.com/rudderlabs/rudder-server/commit/2541b1cb64ca54fb998776e423305698cd1b6971))


### Miscellaneous

* **deps:** bump cloud.google.com/go/storage from 1.49.0 to 1.50.0 in the frequent group ([#5424](https://github.com/rudderlabs/rudder-server/issues/5424)) ([24a47ca](https://github.com/rudderlabs/rudder-server/commit/24a47ca199d9f7895b93b9686859f97e9016b4af))
* **deps:** bump github.com/aws/aws-sdk-go from 1.55.5 to 1.55.6 in the frequent group ([#5438](https://github.com/rudderlabs/rudder-server/issues/5438)) ([e41bc03](https://github.com/rudderlabs/rudder-server/commit/e41bc037858e2a4b38eca3ae71b21e9a91e8609c))
* **deps:** bump github.com/docker/docker from 27.4.1+incompatible to 27.5.0+incompatible in the go-deps group ([#5432](https://github.com/rudderlabs/rudder-server/issues/5432)) ([5fd9fba](https://github.com/rudderlabs/rudder-server/commit/5fd9fba33a426e61517329d61314ce0fc841613f))
* **deps:** bump github.com/linkedin/goavro/v2 from 2.13.0 to 2.13.1 in the go-deps group ([#5427](https://github.com/rudderlabs/rudder-server/issues/5427)) ([7bb084e](https://github.com/rudderlabs/rudder-server/commit/7bb084e4a986d226d6a58cc69a6390b774c77478))
* **deps:** bump github.com/trinodb/trino-go-client from 0.320.0 to 0.321.0 in the go-deps group ([#5425](https://github.com/rudderlabs/rudder-server/issues/5425)) ([e1b756b](https://github.com/rudderlabs/rudder-server/commit/e1b756baa145b92c03203528036103bcccbb6b8d))
* **deps:** bump google.golang.org/api from 0.214.0 to 0.215.0 in the frequent group ([#5415](https://github.com/rudderlabs/rudder-server/issues/5415)) ([b51605a](https://github.com/rudderlabs/rudder-server/commit/b51605af528cda22c1158f4daeae2675d92ee50a))
* **deps:** bump the go-deps group across 1 directory with 5 updates ([#5417](https://github.com/rudderlabs/rudder-server/issues/5417)) ([5ad01b1](https://github.com/rudderlabs/rudder-server/commit/5ad01b1ebebd3c32db2abb95f4d08baa185b95e1))
* **deps:** bump the go-deps group with 2 updates ([#5412](https://github.com/rudderlabs/rudder-server/issues/5412)) ([6c67e4a](https://github.com/rudderlabs/rudder-server/commit/6c67e4a4034e46aaab6ade1051f682e81ef07f2e))
* **deps:** bump the go-deps group with 2 updates ([#5435](https://github.com/rudderlabs/rudder-server/issues/5435)) ([3c7106e](https://github.com/rudderlabs/rudder-server/commit/3c7106ee0e380d49fb46a9a0bda4ecbbcf7054c4))
* **deps:** bump the go-deps group with 2 updates ([#5439](https://github.com/rudderlabs/rudder-server/issues/5439)) ([3258e9d](https://github.com/rudderlabs/rudder-server/commit/3258e9dc936570bdf010a75954703d9216e909b0))
* event_payload column can be JSONB or TEXT ([#5372](https://github.com/rudderlabs/rudder-server/issues/5372)) ([b282c33](https://github.com/rudderlabs/rudder-server/commit/b282c330dcdfabeba25318289308e636f2bd5c26))
* remove customer payloads from warehouse logs ([#5420](https://github.com/rudderlabs/rudder-server/issues/5420)) ([f182738](https://github.com/rudderlabs/rudder-server/commit/f182738df3c92eccbb2b2ee3078de6e11765a6f8))
* replace schema struct with interface to enable feature flagging ([#5426](https://github.com/rudderlabs/rudder-server/issues/5426)) ([cd4a7e1](https://github.com/rudderlabs/rudder-server/commit/cd4a7e1551a2bb42be29f4ffe222f278d4cfe63b))
* return error when json marshal fails ([#5436](https://github.com/rudderlabs/rudder-server/issues/5436)) ([06f02dc](https://github.com/rudderlabs/rudder-server/commit/06f02dcfb92daf42cb6afaa9266389f1be5344b8))
* send sample event to reporting in async destinations ([#5396](https://github.com/rudderlabs/rudder-server/issues/5396)) ([688262e](https://github.com/rudderlabs/rudder-server/commit/688262e8e85692ed0656679d6ad54dfa5fd3c258))
* stat for reporting badger db size ([#5423](https://github.com/rudderlabs/rudder-server/issues/5423)) ([e3ce16a](https://github.com/rudderlabs/rudder-server/commit/e3ce16ada5237bf0b346b5639c391d92f0fa2678))
* transformer 404 error logs ([#5437](https://github.com/rudderlabs/rudder-server/issues/5437)) ([886008a](https://github.com/rudderlabs/rudder-server/commit/886008ac2fa5a17fd16f70a204a0bf6571b8a827))

## [1.40.2](https://github.com/rudderlabs/rudder-server/compare/v1.40.1...v1.40.2) (2025-01-14)


### Bug Fixes

* databricks external location ([#5429](https://github.com/rudderlabs/rudder-server/issues/5429)) ([7a2bcf9](https://github.com/rudderlabs/rudder-server/commit/7a2bcf9e877a901ffcb309fb56fadcf35ff15952))


## [1.40.1](https://github.com/rudderlabs/rudder-server/compare/v1.40.0...v1.40.1) (2025-01-08)


### Bug Fixes

* warehouse router tracker ([#5407](https://github.com/rudderlabs/rudder-server/issues/5407)) ([8e314b6](https://github.com/rudderlabs/rudder-server/commit/8e314b6160c37283fbbe889f1dbad86f994943b1))

## [1.40.0](https://github.com/rudderlabs/rudder-server/compare/v1.39.0...v1.40.0) (2025-01-06)


### Features

* add support for hash to bingads offline conversions ([#5390](https://github.com/rudderlabs/rudder-server/issues/5390)) ([8a186e5](https://github.com/rudderlabs/rudder-server/commit/8a186e59e74772ebf10aca2ec352c6a51537c57a))
* client side load balancing for user transformations ([#5375](https://github.com/rudderlabs/rudder-server/issues/5375)) ([de3e87c](https://github.com/rudderlabs/rudder-server/commit/de3e87c83f4cb0adf6fd4dff0437fbcd7bcd2855))


### Bug Fixes

* allow only enabled dest in backendSubscriber, fix klaviyo bulk ([#5309](https://github.com/rudderlabs/rudder-server/issues/5309)) ([98827e5](https://github.com/rudderlabs/rudder-server/commit/98827e57eae6949ea06bd7a0ca58e678360e66e6))
* bq partitioning for additional columns ([#5293](https://github.com/rudderlabs/rudder-server/issues/5293)) ([98827e5](https://github.com/rudderlabs/rudder-server/commit/98827e57eae6949ea06bd7a0ca58e678360e66e6))
* disable vacuum at startup for reporting ([#5325](https://github.com/rudderlabs/rudder-server/issues/5325)) ([98827e5](https://github.com/rudderlabs/rudder-server/commit/98827e57eae6949ea06bd7a0ca58e678360e66e6))
* klaviyo bulk upload and BingAds OC  ([#5305](https://github.com/rudderlabs/rudder-server/issues/5305)) ([98827e5](https://github.com/rudderlabs/rudder-server/commit/98827e57eae6949ea06bd7a0ca58e678360e66e6))
* processing pickup race condition ([#5374](https://github.com/rudderlabs/rudder-server/issues/5374)) ([b417005](https://github.com/rudderlabs/rudder-server/commit/b4170057d7035303dac762588bba21e2bd6413c1))
* processing pickup race condition ([#5374](https://github.com/rudderlabs/rudder-server/issues/5374)) ([a82aa47](https://github.com/rudderlabs/rudder-server/commit/a82aa4719922f0ff82a938df69b6a83b8979e911))
* processing pickup race condition ([#5374](https://github.com/rudderlabs/rudder-server/issues/5374)) ([dd33fee](https://github.com/rudderlabs/rudder-server/commit/dd33feefa233457fb7667666ede870118d3fc125))
* replay tracking plan bug ([#5389](https://github.com/rudderlabs/rudder-server/issues/5389)) ([b417005](https://github.com/rudderlabs/rudder-server/commit/b4170057d7035303dac762588bba21e2bd6413c1))


### Miscellaneous

* [Snyk] Security upgrade alpine from 3.17 to 3.21.0 ([#5366](https://github.com/rudderlabs/rudder-server/issues/5366)) ([f22e8f4](https://github.com/rudderlabs/rudder-server/commit/f22e8f4bb61893af132f3f4386155c83c695fd51))
* add error msg in the logs when gw req fails ([#5369](https://github.com/rudderlabs/rudder-server/issues/5369)) ([b417005](https://github.com/rudderlabs/rudder-server/commit/b4170057d7035303dac762588bba21e2bd6413c1))
* add error msg in the logs when gw req fails ([#5369](https://github.com/rudderlabs/rudder-server/issues/5369)) ([a82aa47](https://github.com/rudderlabs/rudder-server/commit/a82aa4719922f0ff82a938df69b6a83b8979e911))
* cleanup archiver to use uploadID for filtering ([#5346](https://github.com/rudderlabs/rudder-server/issues/5346)) ([8fa4436](https://github.com/rudderlabs/rudder-server/commit/8fa4436346530817ee512aa0e116f2b1070eb25c))
* collect stats for reporting event sampler ([#5357](https://github.com/rudderlabs/rudder-server/issues/5357)) ([e504d75](https://github.com/rudderlabs/rudder-server/commit/e504d75e4bf1d086596c6360788abef28671d551))
* **deps:** bump google.golang.org/api from 0.211.0 to 0.212.0 in the frequent group ([#5378](https://github.com/rudderlabs/rudder-server/issues/5378)) ([7b46cd2](https://github.com/rudderlabs/rudder-server/commit/7b46cd2eec2f995aff9db6f73bc197b101d145d8))
* **deps:** bump google.golang.org/protobuf from 1.35.2 to 1.36.0 in the go-deps group ([#5379](https://github.com/rudderlabs/rudder-server/issues/5379)) ([7425659](https://github.com/rudderlabs/rudder-server/commit/74256599bbbe460c0166470196704b9de9477c14))
* **deps:** bump the go-deps group across 1 directory with 2 updates ([#5397](https://github.com/rudderlabs/rudder-server/issues/5397)) ([46d9b6a](https://github.com/rudderlabs/rudder-server/commit/46d9b6aa376a6f6c6611d9d7e3bfcbbbbc7fb478))
* **deps:** bump the go-deps group across 1 directory with 2 updates ([#5403](https://github.com/rudderlabs/rudder-server/issues/5403)) ([78fb917](https://github.com/rudderlabs/rudder-server/commit/78fb9178c1bed663c095a7d6506d891279370084))
* **deps:** bump the go-deps group across 1 directory with 4 updates ([#5368](https://github.com/rudderlabs/rudder-server/issues/5368)) ([33a1e30](https://github.com/rudderlabs/rudder-server/commit/33a1e3078dccdd071e555175410c1f461d67b1e6))
* **deps:** bump the go-deps group across 1 directory with 5 updates ([#5386](https://github.com/rudderlabs/rudder-server/issues/5386)) ([471d492](https://github.com/rudderlabs/rudder-server/commit/471d492910cd2fb9722d5d1bf4f8640e6f4a2f0b))
* **deps:** bump the go-deps group with 3 updates ([#5373](https://github.com/rudderlabs/rudder-server/issues/5373)) ([d0ce669](https://github.com/rudderlabs/rudder-server/commit/d0ce6697971851848ad2b0010a8e1aa0e541c513))
* oauth v2 stats refactor ([#5262](https://github.com/rudderlabs/rudder-server/issues/5262)) ([18f4bdf](https://github.com/rudderlabs/rudder-server/commit/18f4bdf0e918f7b8d6792220a9abe6d227377585))
* reduce the error report sample events ([#5371](https://github.com/rudderlabs/rudder-server/issues/5371)) ([989310c](https://github.com/rudderlabs/rudder-server/commit/989310cb109e6bfd675def135ca0974ecf8b52d6))
* remove full vacuum at flusher startup ([#5332](https://github.com/rudderlabs/rudder-server/issues/5332)) ([98827e5](https://github.com/rudderlabs/rudder-server/commit/98827e57eae6949ea06bd7a0ca58e678360e66e6))
* sync release v1.39.0 to main branch ([#5367](https://github.com/rudderlabs/rudder-server/issues/5367)) ([9f79eee](https://github.com/rudderlabs/rudder-server/commit/9f79eee2262b46ecf1fe6e4abce0dcac9cf25eec))

## [1.39.3](https://github.com/rudderlabs/rudder-server/compare/v1.39.2...v1.39.3) (2024-12-23)


### Bug Fixes

* replay tracking plan bug ([#5389](https://github.com/rudderlabs/rudder-server/issues/5389)) ([74056f8](https://github.com/rudderlabs/rudder-server/commit/74056f8211b3ed5b4c3d0485753401371bc53751))

## [1.39.2](https://github.com/rudderlabs/rudder-server/compare/v1.39.1...v1.39.2) (2024-12-18)


### Miscellaneous

* add error msg in the logs when gw req fails ([#5369](https://github.com/rudderlabs/rudder-server/issues/5369)) ([a0ef0f1](https://github.com/rudderlabs/rudder-server/commit/a0ef0f15ca456fc459233bf70c324cc60cfca7f0))

## [1.39.1](https://github.com/rudderlabs/rudder-server/compare/v1.39.0...v1.39.1) (2024-12-17)


### Bug Fixes

* processing pickup race condition ([#5374](https://github.com/rudderlabs/rudder-server/issues/5374)) ([21f0d13](https://github.com/rudderlabs/rudder-server/commit/21f0d13ffb64ff82fc147b46ca72b8e9c672b0ea))

## [1.39.0](https://github.com/rudderlabs/rudder-server/compare/v1.38.0...v1.39.0) (2024-12-10)


### Features

* aggregate reports based on the configured interval before sending to reporting ([#5326](https://github.com/rudderlabs/rudder-server/issues/5326)) ([7262975](https://github.com/rudderlabs/rudder-server/commit/72629750c764cb366a1cad4b8fa7e8b6949efedb))
* async framework handling for failures ([#5330](https://github.com/rudderlabs/rudder-server/issues/5330)) ([7029d7d](https://github.com/rudderlabs/rudder-server/commit/7029d7d89ec3124010ef04942c731f365771e166))
* send one sample event, response per label set in the configured duration ([#5298](https://github.com/rudderlabs/rudder-server/issues/5298)) ([dc446ee](https://github.com/rudderlabs/rudder-server/commit/dc446eed408412419a7c2e990b1f146923b92d84))
* snowpipe http compression for insert request ([#5337](https://github.com/rudderlabs/rudder-server/issues/5337)) ([232b107](https://github.com/rudderlabs/rudder-server/commit/232b107e01f01a0dd29ed5968521048bba93780c))
* snowpipe streaming ([#5110](https://github.com/rudderlabs/rudder-server/issues/5110)) ([34a1caf](https://github.com/rudderlabs/rudder-server/commit/34a1caf7b915a32a1e1e656c85f343411ec43bda))


### Bug Fixes

* allow only enabled dest in backendSubscriber, fix klaviyo bulk ([#5309](https://github.com/rudderlabs/rudder-server/issues/5309)) ([eabfbea](https://github.com/rudderlabs/rudder-server/commit/eabfbea393ac828a15cbd858855bafd4e1572704))
* bq partitioning for additional columns ([#5293](https://github.com/rudderlabs/rudder-server/issues/5293)) ([eabfbea](https://github.com/rudderlabs/rudder-server/commit/eabfbea393ac828a15cbd858855bafd4e1572704))
* bq partitioning for additional columns ([#5293](https://github.com/rudderlabs/rudder-server/issues/5293)) ([86b333c](https://github.com/rudderlabs/rudder-server/commit/86b333c751ff8e410449bf59de4cca19ae51d0e0))
* bq partitioning for additional columns ([#5293](https://github.com/rudderlabs/rudder-server/issues/5293)) ([32cc205](https://github.com/rudderlabs/rudder-server/commit/32cc2051d9af09b2dc3dfa06e756d2ac2ebda8d7))
* bulk add columns ([#5358](https://github.com/rudderlabs/rudder-server/issues/5358)) ([f05fa25](https://github.com/rudderlabs/rudder-server/commit/f05fa2525a6e2c96eb5351f1dcd4249a7c69cc38))
* exclude window feature for single-digit minute values ([#5266](https://github.com/rudderlabs/rudder-server/issues/5266)) ([#5294](https://github.com/rudderlabs/rudder-server/issues/5294)) ([423fce3](https://github.com/rudderlabs/rudder-server/commit/423fce31715247bd22dfd4f594b1f2e29b37951b))
* json marshal l errors when parsing poll response from klaviyo ([#5316](https://github.com/rudderlabs/rudder-server/issues/5316)) ([446666b](https://github.com/rudderlabs/rudder-server/commit/446666b48289d644c05a4f8d74f82d25a9afb4bd))
* klaviyo bulk upload and BingAds OC  ([#5305](https://github.com/rudderlabs/rudder-server/issues/5305)) ([eabfbea](https://github.com/rudderlabs/rudder-server/commit/eabfbea393ac828a15cbd858855bafd4e1572704))
* klaviyo bulk upload and BingAds OC  ([#5305](https://github.com/rudderlabs/rudder-server/issues/5305)) ([86b333c](https://github.com/rudderlabs/rudder-server/commit/86b333c751ff8e410449bf59de4cca19ae51d0e0))
* reporting type status detail ([#5345](https://github.com/rudderlabs/rudder-server/issues/5345)) ([8bbb818](https://github.com/rudderlabs/rudder-server/commit/8bbb818d1f60e73cea04353e1718ee5b9deb5c6b))
* reports aggregation query to select sample_event and sample_response correctly ([#5360](https://github.com/rudderlabs/rudder-server/issues/5360)) ([cd94dac](https://github.com/rudderlabs/rudder-server/commit/cd94dace28f445bce1f2aecf185c78e81ba2948d))
* struct tag for connection details reporting type ([#5342](https://github.com/rudderlabs/rudder-server/issues/5342)) ([fa8585e](https://github.com/rudderlabs/rudder-server/commit/fa8585ef0fc93b7deb049ef8a7c31bc1bc4b48e6))
* update validation error struct ([#5329](https://github.com/rudderlabs/rudder-server/issues/5329)) ([e4d2abf](https://github.com/rudderlabs/rudder-server/commit/e4d2abf187c4f7207d62d5e9a570ee469c46e1e4))


### Miscellaneous

* cleanup staging repo to use upload_id for queries ([#5340](https://github.com/rudderlabs/rudder-server/issues/5340)) ([4ac2de1](https://github.com/rudderlabs/rudder-server/commit/4ac2de1f97b9c1e45b30a1ec288bdd22d104cd6e))
* **deps:** bump codecov/codecov-action from 4 to 5 ([#5301](https://github.com/rudderlabs/rudder-server/issues/5301)) ([7aa1895](https://github.com/rudderlabs/rudder-server/commit/7aa18959cf0757495cc42d3abfe65d13ee38feec))
* **deps:** bump github.com/confluentinc/confluent-kafka-go/v2 from 2.6.0 to 2.6.1 in the go-deps group ([#5307](https://github.com/rudderlabs/rudder-server/issues/5307)) ([84bc311](https://github.com/rudderlabs/rudder-server/commit/84bc3110fc0308cbed1f7cc76d4736026295f08c))
* **deps:** bump github.com/dgraph-io/badger/v4 from 4.3.1 to 4.4.0 in the go-deps group ([#5287](https://github.com/rudderlabs/rudder-server/issues/5287)) ([0d86d83](https://github.com/rudderlabs/rudder-server/commit/0d86d83fe495051c31d9a63e7f4f7be66468946b))
* **deps:** bump github.com/dgraph-io/badger/v4 from 4.4.0 to 4.5.0 in the go-deps group ([#5328](https://github.com/rudderlabs/rudder-server/issues/5328)) ([38045d1](https://github.com/rudderlabs/rudder-server/commit/38045d1338899a83700d19998bb888346ad6c7f4))
* **deps:** bump github.com/rudderlabs/rudder-go-kit from 0.44.0 to 0.45.0 in the go-deps group ([#5303](https://github.com/rudderlabs/rudder-server/issues/5303)) ([b79444f](https://github.com/rudderlabs/rudder-server/commit/b79444f90e7d1c943540893aa6cf7f145368620e))
* **deps:** bump github.com/snowflakedb/gosnowflake from 1.12.0 to 1.12.1 in the go-deps group ([#5349](https://github.com/rudderlabs/rudder-server/issues/5349)) ([5f95607](https://github.com/rudderlabs/rudder-server/commit/5f9560774958e9c38097a19b9123e18ef4d61150))
* **deps:** bump google.golang.org/api from 0.204.0 to 0.205.0 in the frequent group ([#5265](https://github.com/rudderlabs/rudder-server/issues/5265)) ([0b4d6b1](https://github.com/rudderlabs/rudder-server/commit/0b4d6b1f62efec923218ec3e1276d9c7b609ebc2))
* **deps:** bump google.golang.org/api from 0.206.0 to 0.207.0 in the frequent group ([#5313](https://github.com/rudderlabs/rudder-server/issues/5313)) ([f908e21](https://github.com/rudderlabs/rudder-server/commit/f908e213c1d36a030fce30478250eea9ed2bb9ad))
* **deps:** bump google.golang.org/protobuf from 1.35.1 to 1.35.2 in the go-deps group ([#5297](https://github.com/rudderlabs/rudder-server/issues/5297)) ([6bb04e7](https://github.com/rudderlabs/rudder-server/commit/6bb04e72efc2b63d06b487eab536d54f50fed344))
* **deps:** bump the frequent group across 1 directory with 2 updates ([#5344](https://github.com/rudderlabs/rudder-server/issues/5344)) ([815dded](https://github.com/rudderlabs/rudder-server/commit/815dded7477ebd9a2c4e98038c5358d5295089df))
* **deps:** bump the frequent group with 2 updates ([#5300](https://github.com/rudderlabs/rudder-server/issues/5300)) ([fae8bbb](https://github.com/rudderlabs/rudder-server/commit/fae8bbb718c8e1a3f001c96aec3adf609d41e73d))
* **deps:** bump the frequent group with 2 updates ([#5348](https://github.com/rudderlabs/rudder-server/issues/5348)) ([7ffac25](https://github.com/rudderlabs/rudder-server/commit/7ffac2510f4e2e8e69d510b90a51e20723642075))
* **deps:** bump the go-deps group across 1 directory with 7 updates ([#5323](https://github.com/rudderlabs/rudder-server/issues/5323)) ([a9bd822](https://github.com/rudderlabs/rudder-server/commit/a9bd82225e93d78b02e770690eae3086dca3271a))
* **deps:** bump the go-deps group with 2 updates ([#5291](https://github.com/rudderlabs/rudder-server/issues/5291)) ([288a5f3](https://github.com/rudderlabs/rudder-server/commit/288a5f3be16511833074978f04732db9331180fb))
* **deps:** bump the go-deps group with 2 updates ([#5343](https://github.com/rudderlabs/rudder-server/issues/5343)) ([fc1684d](https://github.com/rudderlabs/rudder-server/commit/fc1684db5121bef29a6cb8870ac093398ab8dada))
* drop upload id from wh_schema ([#5336](https://github.com/rudderlabs/rudder-server/issues/5336)) ([e46ce86](https://github.com/rudderlabs/rudder-server/commit/e46ce86ad08e224644bf37b51628b5cf105c7123))
* error reporting to drive category from stats ([#5327](https://github.com/rudderlabs/rudder-server/issues/5327)) ([da76f4e](https://github.com/rudderlabs/rudder-server/commit/da76f4e470b87a97c9393cb58da062ed36ba42bd))
* minor fixes ([#5318](https://github.com/rudderlabs/rudder-server/issues/5318)) ([e7599ca](https://github.com/rudderlabs/rudder-server/commit/e7599ca07818b4027294f3bd081fd4063f0ab062))
* moving docker login before buildx in release ([#5364](https://github.com/rudderlabs/rudder-server/issues/5364)) ([26e5f87](https://github.com/rudderlabs/rudder-server/commit/26e5f87d424f212c5951ae7c2ea9d86c3c47d60c))
* optimisations - jobsdb queries ([#5215](https://github.com/rudderlabs/rudder-server/issues/5215)) ([3ed818c](https://github.com/rudderlabs/rudder-server/commit/3ed818c1e1413fd018509f924cffb3225d2533b7))
* poll caching for snowpipe streaming ([#5335](https://github.com/rudderlabs/rudder-server/issues/5335)) ([33e9915](https://github.com/rudderlabs/rudder-server/commit/33e9915931f15d20bcebff0e42984362f1571791))
* remove crash recover from warehouse ([#5290](https://github.com/rudderlabs/rudder-server/issues/5290)) ([9abff79](https://github.com/rudderlabs/rudder-server/commit/9abff799ec597505dd36b0e65aab55571565f290))
* remove unrecognised schema ([#5322](https://github.com/rudderlabs/rudder-server/issues/5322)) ([00ec965](https://github.com/rudderlabs/rudder-server/commit/00ec9657553c551b8519316879cc1ca7054c3952))
* send multiple reports in a single request to reporting ([#5264](https://github.com/rudderlabs/rudder-server/issues/5264)) ([bfbe9f8](https://github.com/rudderlabs/rudder-server/commit/bfbe9f834f39590567d2b67c41d11eaf2f532ad1))
* sync release v1.38.0 to main branch ([#5285](https://github.com/rudderlabs/rudder-server/issues/5285)) ([2195dbd](https://github.com/rudderlabs/rudder-server/commit/2195dbdc09c97270c3bfa3dfc56394eae09bf1f2))
* upgrade dependencies ([#5288](https://github.com/rudderlabs/rudder-server/issues/5288)) ([1956ca4](https://github.com/rudderlabs/rudder-server/commit/1956ca4718b10ab285840bea338bf0822fb93aed))
* upgrade major version pglock ([#5292](https://github.com/rudderlabs/rudder-server/issues/5292)) ([1f575ec](https://github.com/rudderlabs/rudder-server/commit/1f575ec2b5eac32df856ccf2d55ee2d40a516d8e))
* webhook integration tests commandline ([#5286](https://github.com/rudderlabs/rudder-server/issues/5286)) ([1d3ac29](https://github.com/rudderlabs/rudder-server/commit/1d3ac296789c2c65753df4f65ff80d971f4c3a0b))

## [1.38.4](https://github.com/rudderlabs/rudder-server/compare/v1.38.3...v1.38.4) (2024-12-04)


### Bug Fixes

* disable vacuum at startup for reporting ([#5325](https://github.com/rudderlabs/rudder-server/issues/5325)) ([d8fb8be](https://github.com/rudderlabs/rudder-server/commit/d8fb8be7a5ace45b6198579283b4f3b77cf71fbd))


### Miscellaneous

* remove full vacuum at flusher startup ([#5332](https://github.com/rudderlabs/rudder-server/issues/5332)) ([65ab23c](https://github.com/rudderlabs/rudder-server/commit/65ab23c79933d880dfef3dd8ff6e4a150f26435d))

## [1.38.3](https://github.com/rudderlabs/rudder-server/compare/v1.38.2...v1.38.3) (2024-11-20)


### Bug Fixes

* allow only enabled dest in backendSubscriber, fix klaviyo bulk ([#5309](https://github.com/rudderlabs/rudder-server/issues/5309)) ([8808245](https://github.com/rudderlabs/rudder-server/commit/8808245065fb1fcb41d9b1e845b2a69b6847e073))

## [1.38.2](https://github.com/rudderlabs/rudder-server/compare/v1.38.1...v1.38.2) (2024-11-19)


### Bug Fixes

* klaviyo bulk upload and BingAds OC  ([#5305](https://github.com/rudderlabs/rudder-server/issues/5305)) ([9c9ef73](https://github.com/rudderlabs/rudder-server/commit/9c9ef73d16326e4a12a69cebe0f71656b4928d42))

## [1.38.1](https://github.com/rudderlabs/rudder-server/compare/v1.38.0...v1.38.1) (2024-11-14)


### Bug Fixes

* bq partitioning for additional columns ([#5293](https://github.com/rudderlabs/rudder-server/issues/5293)) ([4da3bf1](https://github.com/rudderlabs/rudder-server/commit/4da3bf17e790cbc1876714c401b0895b2e9f8521))

## [1.38.0](https://github.com/rudderlabs/rudder-server/compare/v1.37.0...v1.38.0) (2024-11-11)


### Bug Fixes

* add error logs for handle async for visibility of error ([#5248](https://github.com/rudderlabs/rudder-server/issues/5248)) ([2aae3ec](https://github.com/rudderlabs/rudder-server/commit/2aae3ecba92c3585b98f3bb1470561d80cb49119))
* address flaky marketo test ([#5246](https://github.com/rudderlabs/rudder-server/issues/5246)) ([6abcedd](https://github.com/rudderlabs/rudder-server/commit/6abcedd30ef24a0810ab010bae126020b1391758))
* parse error due incrorrect csv response from marketo-n ([#5252](https://github.com/rudderlabs/rudder-server/issues/5252)) ([2aae3ec](https://github.com/rudderlabs/rudder-server/commit/2aae3ecba92c3585b98f3bb1470561d80cb49119))
* silent ignore of 4xx errors from reporting ([#5253](https://github.com/rudderlabs/rudder-server/issues/5253)) ([9f2b7e7](https://github.com/rudderlabs/rudder-server/commit/9f2b7e7ae2034113f77ad17e7802c134760eb526))
* too many concurrent timer firings ([#5283](https://github.com/rudderlabs/rudder-server/issues/5283)) ([cae62c5](https://github.com/rudderlabs/rudder-server/commit/cae62c50ea5f4fa614071bd7265e586780e1935b))


### Miscellaneous

* **deps:** bump github.com/marcboeker/go-duckdb from 1.8.2 to 1.8.3 in the go-deps group ([#5263](https://github.com/rudderlabs/rudder-server/issues/5263)) ([f7fcd5a](https://github.com/rudderlabs/rudder-server/commit/f7fcd5afb376b90ebd7e08cccb04a6f73710bb87))
* **deps:** bump the go-deps group across 1 directory with 11 updates ([#5260](https://github.com/rudderlabs/rudder-server/issues/5260)) ([d7f2a1b](https://github.com/rudderlabs/rudder-server/commit/d7f2a1b5c8e0671981d2f9e68d70c0415fdd24a8))
* **deps:** bump the go-deps group across 1 directory with 2 updates ([#5240](https://github.com/rudderlabs/rudder-server/issues/5240)) ([4fbb837](https://github.com/rudderlabs/rudder-server/commit/4fbb837f800866f7217e12dd72fe8d68eb95292e))
* **deps:** bump the go-deps group with 3 updates ([#5271](https://github.com/rudderlabs/rudder-server/issues/5271)) ([c2c4cbd](https://github.com/rudderlabs/rudder-server/commit/c2c4cbd53a433a8dbecaae076a5f45345058a402))
* release 1.38.0 ([#5280](https://github.com/rudderlabs/rudder-server/issues/5280)) ([4d48f3c](https://github.com/rudderlabs/rudder-server/commit/4d48f3c5ce28cdc4091d2e73f72b707622b83c47))
* remove unused columns from scylla ([#5261](https://github.com/rudderlabs/rudder-server/issues/5261)) ([d3000d6](https://github.com/rudderlabs/rudder-server/commit/d3000d6ec2d614114cb054d53e0e3c0b00b5ad11))

## [1.37.2](https://github.com/rudderlabs/rudder-server/compare/v1.37.1...v1.37.2) (2024-11-01)


### Bug Fixes

* parse error due incrorrect csv response from marketo-n ([#5252](https://github.com/rudderlabs/rudder-server/issues/5252)) ([76beb84](https://github.com/rudderlabs/rudder-server/commit/76beb846f3302365db891ad5a6ae3b6eea650b9a))

## [1.37.1](https://github.com/rudderlabs/rudder-server/compare/v1.37.0...v1.37.1) (2024-10-30)


### Bug Fixes

* add error logs for handle async for visibility of error ([#5248](https://github.com/rudderlabs/rudder-server/issues/5248)) ([03d2472](https://github.com/rudderlabs/rudder-server/commit/03d2472d757c2faa3b84b9f88b97b5e4d9fa3c19))

## [1.37.0](https://github.com/rudderlabs/rudder-server/compare/v1.36.0...v1.37.0) (2024-10-28)


### Features

* introduce batch read for scylla ([#5212](https://github.com/rudderlabs/rudder-server/issues/5212)) ([ab62155](https://github.com/rudderlabs/rudder-server/commit/ab62155cbf3e3a40076ddb741b4af876048d5baa))
* onboard initial marketo builk upload implementation ([#5114](https://github.com/rudderlabs/rudder-server/issues/5114)) ([ad598b0](https://github.com/rudderlabs/rudder-server/commit/ad598b0e422cfc79c29b644cbe3bde628d7d47b5))


### Bug Fixes

* common db pool config wasn't reloadable ([#5210](https://github.com/rudderlabs/rudder-server/issues/5210)) ([ace1447](https://github.com/rudderlabs/rudder-server/commit/ace14476c4a8d413569338fafac5d150e8cdc876))
* dedup - use writeBatch to put keys in badger ([#5204](https://github.com/rudderlabs/rudder-server/issues/5204)) ([9683021](https://github.com/rudderlabs/rudder-server/commit/9683021e745b01b35e64ce5e7a99311955481ac1))


### Miscellaneous

* **deps:** bump cloud.google.com/go/storage from 1.44.0 to 1.45.0 in the frequent group ([#5208](https://github.com/rudderlabs/rudder-server/issues/5208)) ([da9f8c8](https://github.com/rudderlabs/rudder-server/commit/da9f8c86773bb38106420c93be304f1da9269403))
* **deps:** bump google.golang.org/api from 0.200.0 to 0.201.0 in the frequent group ([#5203](https://github.com/rudderlabs/rudder-server/issues/5203)) ([bf2b4c6](https://github.com/rudderlabs/rudder-server/commit/bf2b4c65ef66f1968d9c3e3f049121b2ea87d78f))
* **deps:** bump the frequent group across 1 directory with 2 updates ([#5221](https://github.com/rudderlabs/rudder-server/issues/5221)) ([f7a04a3](https://github.com/rudderlabs/rudder-server/commit/f7a04a39c07e3e9d15fefeecaa4c32ddde02d7eb))
* **deps:** bump the go-deps group across 1 directory with 5 updates ([#5201](https://github.com/rudderlabs/rudder-server/issues/5201)) ([6edd75f](https://github.com/rudderlabs/rudder-server/commit/6edd75fafbbbee40e685ce3c99e884f232ef5942))
* **deps:** bump the go-deps group with 3 updates ([#5209](https://github.com/rudderlabs/rudder-server/issues/5209)) ([12cc5e8](https://github.com/rudderlabs/rudder-server/commit/12cc5e801cbc51a1f4059adac4a558d88e50ea17))
* reduce metrics cardinality ([#5222](https://github.com/rudderlabs/rudder-server/issues/5222)) ([18c102f](https://github.com/rudderlabs/rudder-server/commit/18c102fcfe56523fee6d8b9594a2f03399b3118f))
* remove git submodule ([b3535cd](https://github.com/rudderlabs/rudder-server/commit/b3535cd30f86a8d242ac632079f95c29e991ece7))
* remove old replay code ([#5198](https://github.com/rudderlabs/rudder-server/issues/5198)) ([59454eb](https://github.com/rudderlabs/rudder-server/commit/59454ebe16a5ea3382da574b88e5ad837c6b205c))
* remove unused rudder cli code ([#5199](https://github.com/rudderlabs/rudder-server/issues/5199)) ([4494209](https://github.com/rudderlabs/rudder-server/commit/4494209142d8bdc5c3d2f232910f297887f904d4))
* webhook v0 deprecation while defaulting to v1 ([#5187](https://github.com/rudderlabs/rudder-server/issues/5187)) ([9d27a0f](https://github.com/rudderlabs/rudder-server/commit/9d27a0f62063c978e08d029c0d3dfba8686be02f))

## [1.36.0](https://github.com/rudderlabs/rudder-server/compare/v1.35.1...v1.36.0) (2024-10-14)


### Features

* introduce merge window for snowflake ingestion ([#5160](https://github.com/rudderlabs/rudder-server/issues/5160)) ([0e44f18](https://github.com/rudderlabs/rudder-server/commit/0e44f186675fd57c954a23b81c8c00c0b28410f2))


### Bug Fixes

* bigquery validations for partition column and type ([#5168](https://github.com/rudderlabs/rudder-server/issues/5168)) ([72443b2](https://github.com/rudderlabs/rudder-server/commit/72443b2e3d8a69f194a571ff3c0f83d9fdb55b48))
* change retl check to source category ([#5167](https://github.com/rudderlabs/rudder-server/issues/5167)) ([72443b2](https://github.com/rudderlabs/rudder-server/commit/72443b2e3d8a69f194a571ff3c0f83d9fdb55b48))
* clickhouse temporary files deletion happening twice ([#5182](https://github.com/rudderlabs/rudder-server/issues/5182)) ([9f52106](https://github.com/rudderlabs/rudder-server/commit/9f52106dc180649e2169d0529d1eefeded602ace))
* set hosted secret as auth instead of workspace token ([#5181](https://github.com/rudderlabs/rudder-server/issues/5181)) ([519f3c6](https://github.com/rudderlabs/rudder-server/commit/519f3c641597404f236acc37cdbe9d1f715c5e3c))
* sourceID and originalSourceID not flipped before transformation ([#5177](https://github.com/rudderlabs/rudder-server/issues/5177)) ([72443b2](https://github.com/rudderlabs/rudder-server/commit/72443b2e3d8a69f194a571ff3c0f83d9fdb55b48))


### Miscellaneous

* add metrics and logs for source webhooks ([#5078](https://github.com/rudderlabs/rudder-server/issues/5078)) ([e7cccae](https://github.com/rudderlabs/rudder-server/commit/e7cccae19377281d41eb50f8635857032081dbf8))
* add stats to dedup module ([#5190](https://github.com/rudderlabs/rudder-server/issues/5190)) ([f305282](https://github.com/rudderlabs/rudder-server/commit/f305282f98ded5b2edb1c000af8ff2c69e94405d))
* cleanup old jobs(beyond maxAge) at startup ([#5188](https://github.com/rudderlabs/rudder-server/issues/5188)) ([3dff5e6](https://github.com/rudderlabs/rudder-server/commit/3dff5e649ac8ab5c5a3f991e54b0cbf5401cb8ad))
* cleanup warehouse ([#5150](https://github.com/rudderlabs/rudder-server/issues/5150)) ([7818610](https://github.com/rudderlabs/rudder-server/commit/78186105fe2422de9e14b8a8562b690c55351868))
* **deps:** bump cloud.google.com/go/bigquery from 1.63.0 to 1.63.1 in the frequent group ([#5161](https://github.com/rudderlabs/rudder-server/issues/5161)) ([3d4ebf8](https://github.com/rudderlabs/rudder-server/commit/3d4ebf82588a87ea9cc933bf37b8bce0b0331b2c))
* **deps:** bump cloud.google.com/go/storage from 1.43.0 to 1.44.0 in the frequent group ([#5173](https://github.com/rudderlabs/rudder-server/issues/5173)) ([a136618](https://github.com/rudderlabs/rudder-server/commit/a136618545a2f89449ea2f95a63b6cbd24650a1d))
* **deps:** bump github.com/snowflakedb/gosnowflake from 1.11.1 to 1.11.2 in the go-deps group ([#5174](https://github.com/rudderlabs/rudder-server/issues/5174)) ([bf45d23](https://github.com/rudderlabs/rudder-server/commit/bf45d23f18e1c0d2dae8f944006d5644210dbf4b))
* **deps:** bump rudderlabs/pr-description-enforcer from 1.0.0 to 1.1.0 ([#5162](https://github.com/rudderlabs/rudder-server/issues/5162)) ([a52a071](https://github.com/rudderlabs/rudder-server/commit/a52a071f5ce5da00a2ed8ce574d9633664671a02))
* **deps:** bump the go-deps group across 1 directory with 8 updates ([#5189](https://github.com/rudderlabs/rudder-server/issues/5189)) ([0561ee2](https://github.com/rudderlabs/rudder-server/commit/0561ee26cb6c2eee8268b5e950fcf77ceb14be36))
* **deps:** bump the go-deps group across 1 directory with 9 updates ([#5158](https://github.com/rudderlabs/rudder-server/issues/5158)) ([6171604](https://github.com/rudderlabs/rudder-server/commit/6171604437e08869078876769e5bd8d2c8b8a98d))
* fix jobsdb flaky test ([#5197](https://github.com/rudderlabs/rudder-server/issues/5197)) ([192025a](https://github.com/rudderlabs/rudder-server/commit/192025a2174eb360c4524df93857ca9e988b0848))
* fix stuck runUploadJobAllocator ([#5191](https://github.com/rudderlabs/rudder-server/issues/5191)) ([ae9d984](https://github.com/rudderlabs/rudder-server/commit/ae9d984046988069adf2b6743bdd0c376742d1e5))
* one (*sql.DB) pool for all jobsdb ([#5170](https://github.com/rudderlabs/rudder-server/issues/5170)) ([261aa60](https://github.com/rudderlabs/rudder-server/commit/261aa60e1119ea26c6b7ced7dbf87c64fda9f5e8))
* sync release v1.35.2 to main branch ([#5172](https://github.com/rudderlabs/rudder-server/issues/5172)) ([2fa0fa0](https://github.com/rudderlabs/rudder-server/commit/2fa0fa07b13fd22a46fa63088bcc2cd34e2a040c))
* trim eventNames sent to reporting if length exceeds 50 characters ([#5171](https://github.com/rudderlabs/rudder-server/issues/5171)) ([87283c4](https://github.com/rudderlabs/rudder-server/commit/87283c4a8de9f96eb6cc9e1232a6711845e6cf1e))
* update event_delivery_time histogram buckets ([#5186](https://github.com/rudderlabs/rudder-server/issues/5186)) ([68b1ad5](https://github.com/rudderlabs/rudder-server/commit/68b1ad55491d7fe05aaea1a1360c2d3e354e9a05))

## [1.35.3](https://github.com/rudderlabs/rudder-server/compare/v1.35.2...v1.35.3) (2024-10-08)


### Bug Fixes

* sourceID and originalSourceID not flipped before transformation ([#5177](https://github.com/rudderlabs/rudder-server/issues/5177)) ([7b60b67](https://github.com/rudderlabs/rudder-server/commit/7b60b6718e5eab4712ca2ee312abe7c5ab691dac))

## [1.35.2](https://github.com/rudderlabs/rudder-server/compare/v1.35.1...v1.35.2) (2024-10-04)


### Bug Fixes

* bigquery validations for partition column and type ([#5168](https://github.com/rudderlabs/rudder-server/issues/5168)) ([a2af47a](https://github.com/rudderlabs/rudder-server/commit/a2af47afe735210dd8355f141a8d38d298bfb2b5))
* change retl check to source category ([#5167](https://github.com/rudderlabs/rudder-server/issues/5167)) ([3ed1302](https://github.com/rudderlabs/rudder-server/commit/3ed1302abaebc255ed194da51aa16ffed1a7c191))

## [1.35.1](https://github.com/rudderlabs/rudder-server/compare/v1.35.0...v1.35.1) (2024-10-03)


### Miscellaneous

* remove panic on NewDatabaseSQLStats Register from various reports ([#5163](https://github.com/rudderlabs/rudder-server/issues/5163)) ([af83259](https://github.com/rudderlabs/rudder-server/commit/af832599da56dc8831ac759adadb5531513d1492))

## [1.35.0](https://github.com/rudderlabs/rudder-server/compare/v1.34.1...v1.35.0) (2024-10-01)


### Features

* add reason for discards [PIPE-1473] ([#5088](https://github.com/rudderlabs/rudder-server/issues/5088)) ([f835aa7](https://github.com/rudderlabs/rudder-server/commit/f835aa7b8d9f207e54ced23665dfee501355741f))
* bq configurable partitions ([#5133](https://github.com/rudderlabs/rudder-server/issues/5133)) ([9544374](https://github.com/rudderlabs/rudder-server/commit/9544374a35ba877b316ce9e9d1b662fead509466))
* redshift serverless ([#5144](https://github.com/rudderlabs/rudder-server/issues/5144)) ([e37b0e9](https://github.com/rudderlabs/rudder-server/commit/e37b0e93c277500f81eeef99c2cd37349a2a2159))


### Bug Fixes

* add messageId, rudderId and type based on new schema ([#5140](https://github.com/rudderlabs/rudder-server/issues/5140)) ([f6f6dfa](https://github.com/rudderlabs/rudder-server/commit/f6f6dfaaace632eb81221cea54b9ecdb187e6eda))
* remove legacy hosted code which changes connectionToken ([#5126](https://github.com/rudderlabs/rudder-server/issues/5126)) ([100b3d9](https://github.com/rudderlabs/rudder-server/commit/100b3d96c9923d17b5ff7b208067651ea6238c54))
* wrong filtering while killing dangling connections ([#5142](https://github.com/rudderlabs/rudder-server/issues/5142)) ([0536285](https://github.com/rudderlabs/rudder-server/commit/053628514bf6cbd3726804aa99cd6ce710d46f49))


### Miscellaneous

* add db.sql stat collector ([#5146](https://github.com/rudderlabs/rudder-server/issues/5146)) ([61e947c](https://github.com/rudderlabs/rudder-server/commit/61e947ceffb58d9ea308187e9f6dd42672f78b72))
* add gitleaks scan ([#5036](https://github.com/rudderlabs/rudder-server/issues/5036)) ([5bda381](https://github.com/rudderlabs/rudder-server/commit/5bda381a60ac928a92ca17bfbd5461623bb4218c))
* change scylla strategy to single table ([#5115](https://github.com/rudderlabs/rudder-server/issues/5115)) ([7e56e43](https://github.com/rudderlabs/rudder-server/commit/7e56e437d91c80935f984a2fcd16dcc84d12fa3d))
* emit event_delivery_time metric at staging file level ([#5136](https://github.com/rudderlabs/rudder-server/issues/5136)) ([23f943e](https://github.com/rudderlabs/rudder-server/commit/23f943e406cb6c3f67ece51bf567b6ff49b2a780))
* jit secrets ([#4995](https://github.com/rudderlabs/rudder-server/issues/4995)) ([615833e](https://github.com/rudderlabs/rudder-server/commit/615833ea84b0a84e93bd8f269bd438f9e99cf963))
* no full vacuum for various reports tables ([#5120](https://github.com/rudderlabs/rudder-server/issues/5120)) ([6e8b03e](https://github.com/rudderlabs/rudder-server/commit/6e8b03e00bc432adeac35f50238ba1a3560b88c2))
* optimise config backend revisionId calls ([#5139](https://github.com/rudderlabs/rudder-server/issues/5139)) ([62143dc](https://github.com/rudderlabs/rudder-server/commit/62143dc5bd94d51cc37e680c3fb3bd9b09624b6f))
* revert "chore: trim eventNames sent to reporting if length exceeds 50 characters" ([#5155](https://github.com/rudderlabs/rudder-server/issues/5155)) ([17c5ad7](https://github.com/rudderlabs/rudder-server/commit/17c5ad77945de9832d57e152a13d259fc65b9b8c))
* revert setting max idle connections for jobsdb ([#5151](https://github.com/rudderlabs/rudder-server/issues/5151)) ([ef57540](https://github.com/rudderlabs/rudder-server/commit/ef5754089d45c231995993d354651b8cf0b413dc))
* schema and record assertions in warehouse integration test ([#5091](https://github.com/rudderlabs/rudder-server/issues/5091)) ([336b876](https://github.com/rudderlabs/rudder-server/commit/336b876f2d5dc334359d99593baa2b9295769541))
* sync release v1.34.0 to main branch ([#5113](https://github.com/rudderlabs/rudder-server/issues/5113)) ([336b876](https://github.com/rudderlabs/rudder-server/commit/336b876f2d5dc334359d99593baa2b9295769541))
* trim eventNames sent to reporting if length exceeds 50 characters ([#5138](https://github.com/rudderlabs/rudder-server/issues/5138)) ([33b5f63](https://github.com/rudderlabs/rudder-server/commit/33b5f6341089651ce0599f08c6df9e322146d993))
* users context traits and populate users fields ([#5135](https://github.com/rudderlabs/rudder-server/issues/5135)) ([243a4a7](https://github.com/rudderlabs/rudder-server/commit/243a4a7be6bce84779d2f5824175dc03b0989456))

## [1.34.1](https://github.com/rudderlabs/rudder-server/compare/v1.34.0...v1.34.1) (2024-09-23)


### Miscellaneous

* set maxIdleConns for jobsdb handles and emit (*sql.DB).Stats ([#5123](https://github.com/rudderlabs/rudder-server/issues/5123)) ([2aafc50](https://github.com/rudderlabs/rudder-server/commit/2aafc5054295b42b107d94543f50e0cabdb24fdd))

## [1.34.0](https://github.com/rudderlabs/rudder-server/compare/v1.33.1...v1.34.0) (2024-09-18)


### Features

* enable retention period for warehouse uploads ([#5045](https://github.com/rudderlabs/rudder-server/issues/5045)) ([b4f18d2](https://github.com/rudderlabs/rudder-server/commit/b4f18d28279c7585f7904363be7bf250437278b9))


### Bug Fixes

* datalake spark flaky test ([#5075](https://github.com/rudderlabs/rudder-server/issues/5075)) ([57dd8c1](https://github.com/rudderlabs/rudder-server/commit/57dd8c18ec0fb11775020841611908d9c1d4d9a3))
* each router handle stores the entire connections map ([#5109](https://github.com/rudderlabs/rudder-server/issues/5109)) ([dfbfa78](https://github.com/rudderlabs/rudder-server/commit/dfbfa788bcb0f886de11a3ffe54c4eb9a479d837))
* error reporting lag and pii handle ([#5028](https://github.com/rudderlabs/rudder-server/issues/5028)) ([40a5446](https://github.com/rudderlabs/rudder-server/commit/40a5446fa269a7861773dbaa14c8acc123c8112e))
* gateway internal batch endpoint stats ([#5089](https://github.com/rudderlabs/rudder-server/issues/5089)) ([bbaaabd](https://github.com/rudderlabs/rudder-server/commit/bbaaabd03a7aef6e26227adbdfdba457a71fdd39))
* prevent badgerdb hang when closing without prior operations ([#5074](https://github.com/rudderlabs/rudder-server/issues/5074)) ([9a4b843](https://github.com/rudderlabs/rudder-server/commit/9a4b8439dfea3ab46aa6da4d179192502337b230))
* replace counter with gauge cron tracker alert ([#5084](https://github.com/rudderlabs/rudder-server/issues/5084)) ([dc7d6ef](https://github.com/rudderlabs/rudder-server/commit/dc7d6ef441ae28a800fcb7f0c9f73fda33b5192f))
* reporting from warehouse module for failing uploads ([#5044](https://github.com/rudderlabs/rudder-server/issues/5044)) ([ec92f31](https://github.com/rudderlabs/rudder-server/commit/ec92f3120d2b4595af0530f16310f725a66248bf))
* revert support for webhook headers ([#5064](https://github.com/rudderlabs/rudder-server/issues/5064)) ([df7e02f](https://github.com/rudderlabs/rudder-server/commit/df7e02f77db50c397e42ea6524099187e4519152))
* webhook integration tests ([#5061](https://github.com/rudderlabs/rudder-server/issues/5061)) ([b4f18d2](https://github.com/rudderlabs/rudder-server/commit/b4f18d28279c7585f7904363be7bf250437278b9))


### Miscellaneous

* add trufflehog scan step before image push ([#5035](https://github.com/rudderlabs/rudder-server/issues/5035)) ([b4f18d2](https://github.com/rudderlabs/rudder-server/commit/b4f18d28279c7585f7904363be7bf250437278b9))
* delete load files post successful upload ([#5050](https://github.com/rudderlabs/rudder-server/issues/5050)) ([d9c5c79](https://github.com/rudderlabs/rudder-server/commit/d9c5c7997de9964551a2d1101a6e638920d80db2))
* deps upgrade ([#5081](https://github.com/rudderlabs/rudder-server/issues/5081)) ([6493beb](https://github.com/rudderlabs/rudder-server/commit/6493beb18c92373b0796b3413849ecf6e1e37683))
* **deps:** bump the go-deps group across 1 directory with 4 updates ([#5090](https://github.com/rudderlabs/rudder-server/issues/5090)) ([63c4033](https://github.com/rudderlabs/rudder-server/commit/63c403395cff4fbff21feef93f743f9401f42907))
* **deps:** bump the go-deps group across 1 directory with 6 updates ([#5058](https://github.com/rudderlabs/rudder-server/issues/5058)) ([b4f18d2](https://github.com/rudderlabs/rudder-server/commit/b4f18d28279c7585f7904363be7bf250437278b9))
* **deps:** bump the go-deps group with 2 updates ([#5059](https://github.com/rudderlabs/rudder-server/issues/5059)) ([b4f18d2](https://github.com/rudderlabs/rudder-server/commit/b4f18d28279c7585f7904363be7bf250437278b9))
* for bigquery FORCE_RUN_INTEGRATION_TESTS ([#5060](https://github.com/rudderlabs/rudder-server/issues/5060)) ([ff271e5](https://github.com/rudderlabs/rudder-server/commit/ff271e58c91bcf7036ae030887a6b6086f3b214e))
* include transformationId in transformer client metrics ([#5055](https://github.com/rudderlabs/rudder-server/issues/5055)) ([b4f18d2](https://github.com/rudderlabs/rudder-server/commit/b4f18d28279c7585f7904363be7bf250437278b9))
* make scylla hosts as slice ([#5107](https://github.com/rudderlabs/rudder-server/issues/5107)) ([0ada31f](https://github.com/rudderlabs/rudder-server/commit/0ada31fe945df8e3f01090cb6d39b5738bd6adff))
* passing dependency for asyncdestinationmanager ([#5080](https://github.com/rudderlabs/rudder-server/issues/5080)) ([f6271a0](https://github.com/rudderlabs/rudder-server/commit/f6271a0cad08e55c5ac28a19cd2e034a4024ed7d))
* propogate source category to router ([#5085](https://github.com/rudderlabs/rudder-server/issues/5085)) ([f41b9d1](https://github.com/rudderlabs/rudder-server/commit/f41b9d125d83368ff9603c54966eaab54e722592))
* refine error extractor ([#5049](https://github.com/rudderlabs/rudder-server/issues/5049)) ([b4f18d2](https://github.com/rudderlabs/rudder-server/commit/b4f18d28279c7585f7904363be7bf250437278b9))
* remove multiGzipWriter ([#5016](https://github.com/rudderlabs/rudder-server/issues/5016)) ([b4f18d2](https://github.com/rudderlabs/rudder-server/commit/b4f18d28279c7585f7904363be7bf250437278b9))
* remove workspace table ([#4952](https://github.com/rudderlabs/rudder-server/issues/4952)) ([b4f18d2](https://github.com/rudderlabs/rudder-server/commit/b4f18d28279c7585f7904363be7bf250437278b9))
* sample events based on stage of failure ([#4999](https://github.com/rudderlabs/rudder-server/issues/4999)) ([b4f18d2](https://github.com/rudderlabs/rudder-server/commit/b4f18d28279c7585f7904363be7bf250437278b9))
* send connection config to router transform ([#4903](https://github.com/rudderlabs/rudder-server/issues/4903)) ([b4f18d2](https://github.com/rudderlabs/rudder-server/commit/b4f18d28279c7585f7904363be7bf250437278b9))
* sync 1.33.1 to master ([#5071](https://github.com/rudderlabs/rudder-server/issues/5071)) ([b4f18d2](https://github.com/rudderlabs/rudder-server/commit/b4f18d28279c7585f7904363be7bf250437278b9))
* sync release 1.33.x to master ([#5047](https://github.com/rudderlabs/rudder-server/issues/5047)) ([#5102](https://github.com/rudderlabs/rudder-server/issues/5102)) ([b4f18d2](https://github.com/rudderlabs/rudder-server/commit/b4f18d28279c7585f7904363be7bf250437278b9))
* sync release v1.33.0 to main branch ([#5054](https://github.com/rudderlabs/rudder-server/issues/5054)) ([b4f18d2](https://github.com/rudderlabs/rudder-server/commit/b4f18d28279c7585f7904363be7bf250437278b9))
* trino hive cursor error ([#5024](https://github.com/rudderlabs/rudder-server/issues/5024)) ([b4f18d2](https://github.com/rudderlabs/rudder-server/commit/b4f18d28279c7585f7904363be7bf250437278b9))
* update router reports payload behind a flag, emit stats to observe sizes ([#5067](https://github.com/rudderlabs/rudder-server/issues/5067)) ([7d74183](https://github.com/rudderlabs/rudder-server/commit/7d7418320869b5ed038c29cd5353806408cf17ea))
* update webhook test cases ([#5053](https://github.com/rudderlabs/rudder-server/issues/5053)) ([b4f18d2](https://github.com/rudderlabs/rudder-server/commit/b4f18d28279c7585f7904363be7bf250437278b9))
* upgrade go to 1.23.0 ([#5052](https://github.com/rudderlabs/rudder-server/issues/5052)) ([b4f18d2](https://github.com/rudderlabs/rudder-server/commit/b4f18d28279c7585f7904363be7bf250437278b9))

## [1.33.1](https://github.com/rudderlabs/rudder-server/compare/v1.33.0...v1.33.1) (2024-09-06)


### Bug Fixes

* revert support for webhook headers ([#5064](https://github.com/rudderlabs/rudder-server/issues/5064)) ([56eca34](https://github.com/rudderlabs/rudder-server/commit/56eca3475e24ab9ba12624d2b4015c9d15be7249))

## [1.33.0](https://github.com/rudderlabs/rudder-server/compare/v1.32.0...v1.33.0) (2024-09-02)


### Features

* add support for headers to webhooks ([#5018](https://github.com/rudderlabs/rudder-server/issues/5018)) ([15fa31f](https://github.com/rudderlabs/rudder-server/commit/15fa31f4fdbda218ad3d511e1e309cbef42c3f38))
* onboarding lytics bulk upload ([#5000](https://github.com/rudderlabs/rudder-server/issues/5000)) ([5c38dab](https://github.com/rudderlabs/rudder-server/commit/5c38dabb4d59a060f1243a2f0f1179e00be18d66))
* remove bugsnag for reporting panics ([#5014](https://github.com/rudderlabs/rudder-server/issues/5014)) ([d68ceb3](https://github.com/rudderlabs/rudder-server/commit/d68ceb3503bbcfd260276ebee1fa6bebe721cea1))
* stats for schema size ([#5031](https://github.com/rudderlabs/rudder-server/issues/5031)) ([01b84f4](https://github.com/rudderlabs/rudder-server/commit/01b84f422ffffc95e77800b3655d9a5415ee01ce))


### Bug Fixes

* take tacking plan id from dgsourceTPconfig ([#5041](https://github.com/rudderlabs/rudder-server/issues/5041)) ([f6782c3](https://github.com/rudderlabs/rudder-server/commit/f6782c3a74f9ec1b3fb99fd910d088b9223c504c))


### Miscellaneous

* add sourceCategory label in event_delivery_time metric ([#5004](https://github.com/rudderlabs/rudder-server/issues/5004)) ([a5adab3](https://github.com/rudderlabs/rudder-server/commit/a5adab32e22a39f2cff50eb1d947ab0ab7a5b6b8))
* avoid using global config ([#5001](https://github.com/rudderlabs/rudder-server/issues/5001)) ([26228d8](https://github.com/rudderlabs/rudder-server/commit/26228d80522f3ff713bd4e18c857fbb5aa788ecf))
* avoid using warehouse global config ([26228d8](https://github.com/rudderlabs/rudder-server/commit/26228d80522f3ff713bd4e18c857fbb5aa788ecf))
* **deps:** bump the go-deps group across 1 directory with 18 updates ([#5038](https://github.com/rudderlabs/rudder-server/issues/5038)) ([c18669b](https://github.com/rudderlabs/rudder-server/commit/c18669b6735d936323d873579c6ab47fcec83ec4))
* ignore all x-forwarded headers ([#5032](https://github.com/rudderlabs/rudder-server/issues/5032)) ([e832eae](https://github.com/rudderlabs/rudder-server/commit/e832eaede8356634a74e6b370c5eff5a2b6e7a6f))
* refactor warehouse integration tests ([#5021](https://github.com/rudderlabs/rudder-server/issues/5021)) ([0ca6dbf](https://github.com/rudderlabs/rudder-server/commit/0ca6dbfcd1f316ac91b826e99d9f6ef0c94bb178))
* sync release v1.32.0 to main branch ([#5010](https://github.com/rudderlabs/rudder-server/issues/5010)) ([3865506](https://github.com/rudderlabs/rudder-server/commit/3865506850836c2bdeaf20c90bd1ab26b5b65bcd))
* update event_delivery_time histogram buckets for warehouse ([#5015](https://github.com/rudderlabs/rudder-server/issues/5015)) ([983403c](https://github.com/rudderlabs/rudder-server/commit/983403cf74a65bdcb7a8ba7953f15567141fadad))
* update rudder-go-kit port binding ([#4998](https://github.com/rudderlabs/rudder-server/issues/4998)) ([5327d44](https://github.com/rudderlabs/rudder-server/commit/5327d4413e8aa92ab737243bb45c5971a39e5db8))

## [1.32.0](https://github.com/rudderlabs/rudder-server/compare/v1.31.0...v1.32.0) (2024-08-19)


### Features

* introduce scylla dedup ([#4922](https://github.com/rudderlabs/rudder-server/issues/4922)) ([31a033d](https://github.com/rudderlabs/rudder-server/commit/31a033dd470471226c9153534cc79fd09af92bb9))


### Bug Fixes

* new FileManager for every object storage operation ([#4930](https://github.com/rudderlabs/rudder-server/issues/4930)) ([2572016](https://github.com/rudderlabs/rudder-server/commit/25720169bc602bc9999c04010aae736f7daec485))
* replace gocql/gocql with scylladb/gocql in go.mod ([#4987](https://github.com/rudderlabs/rudder-server/issues/4987)) ([29bccb9](https://github.com/rudderlabs/rudder-server/commit/29bccb9cf1cad47c521ee7dc007a2a3f86722ba0))
* vaccum handling in error detail reports table ([#4945](https://github.com/rudderlabs/rudder-server/issues/4945)) ([e9da649](https://github.com/rudderlabs/rudder-server/commit/e9da649b21f80b9333ce87da91480bd5cdee0067))
* webhook source integration tests ([#4942](https://github.com/rudderlabs/rudder-server/issues/4942)) ([e2fe003](https://github.com/rudderlabs/rudder-server/commit/e2fe00343905a74ef9cd61516b5f319b2fa34712))


### Miscellaneous

* cleanup duplicate minio contents ([#4983](https://github.com/rudderlabs/rudder-server/issues/4983)) ([e5293b8](https://github.com/rudderlabs/rudder-server/commit/e5293b83cee35c4aab1a87a9e930673250f8f5a8))
* **deps:** bump the go-deps group across 1 directory with 9 updates ([#4970](https://github.com/rudderlabs/rudder-server/issues/4970)) ([e9da649](https://github.com/rudderlabs/rudder-server/commit/e9da649b21f80b9333ce87da91480bd5cdee0067))
* enforce max limit for webhook ([#4975](https://github.com/rudderlabs/rudder-server/issues/4975)) ([377887a](https://github.com/rudderlabs/rudder-server/commit/377887a7c03afa55528bcf4087cf15afbb62196d))
* limit max retry interval for transformer ([#5005](https://github.com/rudderlabs/rudder-server/issues/5005)) ([eacbc0f](https://github.com/rudderlabs/rudder-server/commit/eacbc0f816ed57afa164b71fc2437565b035c370))
* load testcases from rudder-transformer ([#4902](https://github.com/rudderlabs/rudder-server/issues/4902)) ([1c2f8db](https://github.com/rudderlabs/rudder-server/commit/1c2f8db093aff0296fac201ccf9688d0be9f4745))
* store anonymous ids in userID hll to optimise storage ([#4988](https://github.com/rudderlabs/rudder-server/issues/4988)) ([4777e68](https://github.com/rudderlabs/rudder-server/commit/4777e682ed94c6df18db2ab2736ef447eb31b4db))
* update destination id label to be consistent with other modules ([#4992](https://github.com/rudderlabs/rudder-server/issues/4992)) ([eae14f8](https://github.com/rudderlabs/rudder-server/commit/eae14f83dafa5a65524a0bf5745b4022f8e265a7))
* update sync-release action to run on all release prs ([#4967](https://github.com/rudderlabs/rudder-server/issues/4967)) ([e9da649](https://github.com/rudderlabs/rudder-server/commit/e9da649b21f80b9333ce87da91480bd5cdee0067))
* vacuum tracked_users_reports table ([#4948](https://github.com/rudderlabs/rudder-server/issues/4948)) ([ce5a009](https://github.com/rudderlabs/rudder-server/commit/ce5a009408d2108dc743fd9a27d155438448907a))

## [1.31.0](https://github.com/rudderlabs/rudder-server/compare/v1.30.4...v1.31.0) (2024-08-05)


### Features

* add file number and same file path prefix in sftp ([#4739](https://github.com/rudderlabs/rudder-server/issues/4739)) ([65ad974](https://github.com/rudderlabs/rudder-server/commit/65ad974b444a97f673aedf6788e28b8993d15343))
* redshift iam support ([#4906](https://github.com/rudderlabs/rudder-server/issues/4906)) ([65ad974](https://github.com/rudderlabs/rudder-server/commit/65ad974b444a97f673aedf6788e28b8993d15343))


### Miscellaneous

* add handling for alias events in tracked users report ([#4899](https://github.com/rudderlabs/rudder-server/issues/4899)) ([65ad974](https://github.com/rudderlabs/rudder-server/commit/65ad974b444a97f673aedf6788e28b8993d15343))
* automate server release on hosted with prerelease ([#4915](https://github.com/rudderlabs/rudder-server/issues/4915)) ([65ad974](https://github.com/rudderlabs/rudder-server/commit/65ad974b444a97f673aedf6788e28b8993d15343))
* change mockgen to uber library ([#4909](https://github.com/rudderlabs/rudder-server/issues/4909)) ([65ad974](https://github.com/rudderlabs/rudder-server/commit/65ad974b444a97f673aedf6788e28b8993d15343))
* **deps:** bump docker/login-action from 3.1.0 to 3.3.0 ([#4914](https://github.com/rudderlabs/rudder-server/issues/4914)) ([65ad974](https://github.com/rudderlabs/rudder-server/commit/65ad974b444a97f673aedf6788e28b8993d15343))
* **deps:** bump github.com/aws/aws-sdk-go from 1.54.19 to 1.54.20 in the frequent group ([#4907](https://github.com/rudderlabs/rudder-server/issues/4907)) ([65ad974](https://github.com/rudderlabs/rudder-server/commit/65ad974b444a97f673aedf6788e28b8993d15343))
* **deps:** bump the frequent group across 1 directory with 3 updates ([#4917](https://github.com/rudderlabs/rudder-server/issues/4917)) ([65ad974](https://github.com/rudderlabs/rudder-server/commit/65ad974b444a97f673aedf6788e28b8993d15343))
* **deps:** bump the go-deps group across 1 directory with 4 updates ([#4912](https://github.com/rudderlabs/rudder-server/issues/4912)) ([65ad974](https://github.com/rudderlabs/rudder-server/commit/65ad974b444a97f673aedf6788e28b8993d15343))
* **deps:** bump the go-deps group across 1 directory with 7 updates ([#4941](https://github.com/rudderlabs/rudder-server/issues/4941)) ([65ad974](https://github.com/rudderlabs/rudder-server/commit/65ad974b444a97f673aedf6788e28b8993d15343))
* **deps:** bump the go-deps group across 1 directory with 9 updates ([#4970](https://github.com/rudderlabs/rudder-server/issues/4970)) ([65ad974](https://github.com/rudderlabs/rudder-server/commit/65ad974b444a97f673aedf6788e28b8993d15343))
* integrate sqlconnect-go for databricks ([#4932](https://github.com/rudderlabs/rudder-server/issues/4932)) ([65ad974](https://github.com/rudderlabs/rudder-server/commit/65ad974b444a97f673aedf6788e28b8993d15343))
* integrate sqlconnect-go for snowflake ([#4936](https://github.com/rudderlabs/rudder-server/issues/4936)) ([65ad974](https://github.com/rudderlabs/rudder-server/commit/65ad974b444a97f673aedf6788e28b8993d15343))
* refactor dedup package ([#4913](https://github.com/rudderlabs/rudder-server/issues/4913)) ([65ad974](https://github.com/rudderlabs/rudder-server/commit/65ad974b444a97f673aedf6788e28b8993d15343))
* sync release v1.30.0 to main branch ([#4918](https://github.com/rudderlabs/rudder-server/issues/4918)) ([65ad974](https://github.com/rudderlabs/rudder-server/commit/65ad974b444a97f673aedf6788e28b8993d15343))
* sync release v1.30.4 to main branch ([#4956](https://github.com/rudderlabs/rudder-server/issues/4956)) ([a9c30ae](https://github.com/rudderlabs/rudder-server/commit/a9c30ae201238306902898e019b1a05deea7df70))
* temp file cleanup for sftp ([#4931](https://github.com/rudderlabs/rudder-server/issues/4931)) ([65ad974](https://github.com/rudderlabs/rudder-server/commit/65ad974b444a97f673aedf6788e28b8993d15343))
* trigger release workflow after release ([#4940](https://github.com/rudderlabs/rudder-server/issues/4940)) ([65ad974](https://github.com/rudderlabs/rudder-server/commit/65ad974b444a97f673aedf6788e28b8993d15343))
* update sync-release action to run on all release prs ([#4967](https://github.com/rudderlabs/rudder-server/issues/4967)) ([65ad974](https://github.com/rudderlabs/rudder-server/commit/65ad974b444a97f673aedf6788e28b8993d15343))

## [1.30.4](https://github.com/rudderlabs/rudder-server/compare/v1.30.3...v1.30.4) (2024-07-31)


### Bug Fixes

* trigger build with empty commit ([#4954](https://github.com/rudderlabs/rudder-server/issues/4954)) ([48d3bc1](https://github.com/rudderlabs/rudder-server/commit/48d3bc1ac1b831617056708cbf263e0ed623fda8))

## [1.30.3](https://github.com/rudderlabs/rudder-server/compare/v1.30.2...v1.30.3) (2024-07-29)


### Bug Fixes

* syncs dashboard ([#4937](https://github.com/rudderlabs/rudder-server/issues/4937)) ([d22720e](https://github.com/rudderlabs/rudder-server/commit/d22720e681e42e9b029b00898d1075aec322e23f))

## [1.30.2](https://github.com/rudderlabs/rudder-server/compare/v1.30.1...v1.30.2) (2024-07-24)


### Bug Fixes

* introduce config for get requests in webhook sources ([#4927](https://github.com/rudderlabs/rudder-server/issues/4927)) ([2494e69](https://github.com/rudderlabs/rudder-server/commit/2494e69cb64b0374f9cbfadcd25f2504c6e813de))

## [1.30.1](https://github.com/rudderlabs/rudder-server/compare/v1.30.0...v1.30.1) (2024-07-24)


### Bug Fixes

* type conversion from float64 to int ([#4921](https://github.com/rudderlabs/rudder-server/issues/4921)) ([f5423ac](https://github.com/rudderlabs/rudder-server/commit/f5423acbfa33bcd4baf4d791940cc6b6a71b147b))

## [1.30.0](https://github.com/rudderlabs/rudder-server/compare/v1.29.0...v1.30.0) (2024-07-22)


### Features

* drop trigger for populating warehouse schema versions ([#4904](https://github.com/rudderlabs/rudder-server/issues/4904)) ([96558d0](https://github.com/rudderlabs/rudder-server/commit/96558d0251a8728a822f8c331f8d5a60b68b1fc9))
* onboard new custom destination: wunderkind ([#4798](https://github.com/rudderlabs/rudder-server/issues/4798)) ([8aa0e49](https://github.com/rudderlabs/rudder-server/commit/8aa0e49a3d38f0b29105c1527ae1cbdb9f307684))


### Bug Fixes

* fill metadata with typer version id if exist ([#4897](https://github.com/rudderlabs/rudder-server/issues/4897)) ([aab477b](https://github.com/rudderlabs/rudder-server/commit/aab477b462e6b4155ecb144f2b7ac4bd091beb6a))
* **gateway:** send on closed chan - (*Handle).webRequestQ ([#4709](https://github.com/rudderlabs/rudder-server/issues/4709)) ([d857284](https://github.com/rudderlabs/rudder-server/commit/d85728447884ad491d028e112d0742758f73a1d6))
* remove successJobs tag from upload in klaviyo bulk ([#4898](https://github.com/rudderlabs/rudder-server/issues/4898)) ([118d01a](https://github.com/rudderlabs/rudder-server/commit/118d01a6154d51703ab08824dcd0b3cd7c6adfc7))


### Miscellaneous

* add integration tests for mtu reporting ([#4860](https://github.com/rudderlabs/rudder-server/issues/4860)) ([784a51c](https://github.com/rudderlabs/rudder-server/commit/784a51cd101d70ca2a2b0e9e5394b26b1b0583d2))
* add missing transformer sent stat ([#4855](https://github.com/rudderlabs/rudder-server/issues/4855)) ([3bc3e38](https://github.com/rudderlabs/rudder-server/commit/3bc3e38ea0af0bfab050d2838ad6c2177443201e))
* add mock reporting server in mtu integration tests ([#4894](https://github.com/rudderlabs/rudder-server/issues/4894)) ([55cdb59](https://github.com/rudderlabs/rudder-server/commit/55cdb59e65570d3234136316c7e1af95c12818ff))
* add tests for processor worker ([#4884](https://github.com/rudderlabs/rudder-server/issues/4884)) ([9db1ea4](https://github.com/rudderlabs/rudder-server/commit/9db1ea4a075f295e7780722211832634a64af40a))
* **deps:** bump github.com/aws/aws-sdk-go from 1.54.14 to 1.54.15 in the frequent group ([#4878](https://github.com/rudderlabs/rudder-server/issues/4878)) ([fe10438](https://github.com/rudderlabs/rudder-server/commit/fe104389765b021c2cb77420b13e7f772bb82a2a))
* **deps:** bump the frequent group across 1 directory with 2 updates ([#4895](https://github.com/rudderlabs/rudder-server/issues/4895)) ([a2137c0](https://github.com/rudderlabs/rudder-server/commit/a2137c07d599ae6cd96ef61c460512b37476e879))
* **deps:** bump the go-deps group across 1 directory with 4 updates ([#4900](https://github.com/rudderlabs/rudder-server/issues/4900)) ([f9a8d13](https://github.com/rudderlabs/rudder-server/commit/f9a8d137effe52283fdf97973841c4bedee6341a))
* flipping SourceID & OriginalSourceID during transformation ([#4887](https://github.com/rudderlabs/rudder-server/issues/4887)) ([009a071](https://github.com/rudderlabs/rudder-server/commit/009a071d05b9ed8bae8182468aec9e20a4516464))
* include extra columns for errors reporting table ([#4891](https://github.com/rudderlabs/rudder-server/issues/4891)) ([6ca22ca](https://github.com/rudderlabs/rudder-server/commit/6ca22ca1280f35f0a621df195e935eff50ed1d60))
* update default mtu config ([#4890](https://github.com/rudderlabs/rudder-server/issues/4890)) ([d962876](https://github.com/rudderlabs/rudder-server/commit/d962876974d1d1f1e84fa8f2c2e615d91ed09a50))
* upgrade go to 1.22.5 ([a80f494](https://github.com/rudderlabs/rudder-server/commit/a80f494e268759cef30e3734b9da1e2828b47735))
* upgrade go v1.22.5 ([#4905](https://github.com/rudderlabs/rudder-server/issues/4905)) ([a80f494](https://github.com/rudderlabs/rudder-server/commit/a80f494e268759cef30e3734b9da1e2828b47735))

## [1.29.0](https://github.com/rudderlabs/rudder-server/compare/v1.28.1...v1.29.0) (2024-07-09)


### Features

* add api to get first aborted uploads in series of continuous aborts ([#4838](https://github.com/rudderlabs/rudder-server/issues/4838)) ([90b48b5](https://github.com/rudderlabs/rudder-server/commit/90b48b55d3ebe6b0a7a471df50d6b3aaec681aed))
* common flusher module for reporting with mtu aggregator ([#4823](https://github.com/rudderlabs/rudder-server/issues/4823)) ([5ceb1d4](https://github.com/rudderlabs/rudder-server/commit/5ceb1d441b737ea9fce7f14cc26f5f33b71f68e0))
* implement an interface to collect data of tracked users ([#4826](https://github.com/rudderlabs/rudder-server/issues/4826)) ([18e4e4f](https://github.com/rudderlabs/rudder-server/commit/18e4e4fa3e3fe6bd8b94b4c267936edb87b3985e))
* push events data from processor to unique users data collector ([#4827](https://github.com/rudderlabs/rudder-server/issues/4827)) ([02e3c13](https://github.com/rudderlabs/rudder-server/commit/02e3c137063cbb60ccfc988fa421c26ca1ac07d8))


### Bug Fixes

* memory leak for clickhouse during loading ([#4829](https://github.com/rudderlabs/rudder-server/issues/4829)) ([4b49dab](https://github.com/rudderlabs/rudder-server/commit/4b49dab5d3fc8c66bae894baaf0be2f913400374))
* trackedUsers reports merging in processor ([#4869](https://github.com/rudderlabs/rudder-server/issues/4869)) ([d263cc5](https://github.com/rudderlabs/rudder-server/commit/d263cc5e02bd9772b1f06a5b121f5bc0338c81c3))
* use safeguard to panic if not stop on time ([#4844](https://github.com/rudderlabs/rudder-server/issues/4844)) ([ca2835e](https://github.com/rudderlabs/rudder-server/commit/ca2835ef1ced57b839e9df60153c930b92e73a7d))


### Miscellaneous

* add metrics for unique users reporter ([#4856](https://github.com/rudderlabs/rudder-server/issues/4856)) ([98bf69a](https://github.com/rudderlabs/rudder-server/commit/98bf69a37c17733acdc07b85dcb55ef68425047f))
* add stage to transformer request time metric ([#4848](https://github.com/rudderlabs/rudder-server/issues/4848)) ([2bbd6e8](https://github.com/rudderlabs/rudder-server/commit/2bbd6e86a0b5a71f9851325f789c2b76ad0a0f83))
* added test for postgres replication ([#4822](https://github.com/rudderlabs/rudder-server/issues/4822)) ([51137d1](https://github.com/rudderlabs/rudder-server/commit/51137d10565856d5ae9023f78973ffc23946c5f6))
* **deps:** bump docker/build-push-action from 5 to 6 ([#4811](https://github.com/rudderlabs/rudder-server/issues/4811)) ([6afed93](https://github.com/rudderlabs/rudder-server/commit/6afed932870233ae7691030cec560891b89b82b3))
* **deps:** bump github.com/aws/aws-sdk-go from 1.54.12 to 1.54.13 in the frequent group ([#4862](https://github.com/rudderlabs/rudder-server/issues/4862)) ([61edea9](https://github.com/rudderlabs/rudder-server/commit/61edea9cfe5a69923d1647e3a7e5b86dd1411f87))
* **deps:** bump github.com/docker/docker from 26.1.4+incompatible to 27.0.0+incompatible ([#4803](https://github.com/rudderlabs/rudder-server/issues/4803)) ([f9ae349](https://github.com/rudderlabs/rudder-server/commit/f9ae349b35202b0e750617f257404880b3914dd6))
* **deps:** bump the frequent group across 1 directory with 2 updates ([#4840](https://github.com/rudderlabs/rudder-server/issues/4840)) ([3ef6403](https://github.com/rudderlabs/rudder-server/commit/3ef640373f3227b541fb0f1f50075e3514f90571))
* **deps:** bump the frequent group across 1 directory with 2 updates ([#4857](https://github.com/rudderlabs/rudder-server/issues/4857)) ([da8ada7](https://github.com/rudderlabs/rudder-server/commit/da8ada7e9645e55820fd480ab8d688f9b2ece69f))
* **deps:** bump the frequent group across 1 directory with 3 updates ([#4846](https://github.com/rudderlabs/rudder-server/issues/4846)) ([60b4294](https://github.com/rudderlabs/rudder-server/commit/60b42943eb9c0e2ac1d4f89bf0d88a95b40dc150))
* **deps:** bump the frequent group with 2 updates ([#4867](https://github.com/rudderlabs/rudder-server/issues/4867)) ([12052e7](https://github.com/rudderlabs/rudder-server/commit/12052e7845cbe14124e6b69b5f3f7951e64fdaf5))
* **deps:** bump the go-deps group across 1 directory with 2 updates ([#4841](https://github.com/rudderlabs/rudder-server/issues/4841)) ([00421e2](https://github.com/rudderlabs/rudder-server/commit/00421e2bbf40625428451e99c8f7e54088ae7e00))
* **deps:** bump the go-deps group across 1 directory with 2 updates ([#4847](https://github.com/rudderlabs/rudder-server/issues/4847)) ([7b905a5](https://github.com/rudderlabs/rudder-server/commit/7b905a5f993a60a3287be208472327d70ad44025))
* **deps:** bump the go-deps group across 1 directory with 2 updates ([#4851](https://github.com/rudderlabs/rudder-server/issues/4851)) ([57b49fb](https://github.com/rudderlabs/rudder-server/commit/57b49fbd130e4ce1e77c8da078979d21e0647a48))
* **deps:** bump the go-deps group across 1 directory with 5 updates ([#4832](https://github.com/rudderlabs/rudder-server/issues/4832)) ([15212e8](https://github.com/rudderlabs/rudder-server/commit/15212e82bac1c97710b59b4f73cc5ed4c77b06ff))
* **deps:** bump the go-deps group across 1 directory with 6 updates ([#4858](https://github.com/rudderlabs/rudder-server/issues/4858)) ([cc773f4](https://github.com/rudderlabs/rudder-server/commit/cc773f4b554d356ca16418653d2823803a87adbf))
* **deps:** bump the go-deps group with 2 updates ([#4863](https://github.com/rudderlabs/rudder-server/issues/4863)) ([a5269f1](https://github.com/rudderlabs/rudder-server/commit/a5269f1dc70d7e275c5f5ed14e903e354078d7ed))
* fix timestamp fields ([#4845](https://github.com/rudderlabs/rudder-server/issues/4845)) ([5e86958](https://github.com/rudderlabs/rudder-server/commit/5e869581b9d67321140725d34634262da3b6aadd))
* postgres index on union users table ([#4879](https://github.com/rudderlabs/rudder-server/issues/4879)) ([ec23141](https://github.com/rudderlabs/rudder-server/commit/ec23141af89bbb51b53673256b78107c2fe52841))
* security upgrade alpine from 3.16 to 3.17 ([#4834](https://github.com/rudderlabs/rudder-server/issues/4834)) ([0ade0ee](https://github.com/rudderlabs/rudder-server/commit/0ade0ee3e1206efa6876746fe28922d79d3a5c82))
* separate dataset index creation ([#4710](https://github.com/rudderlabs/rudder-server/issues/4710)) ([be5ce2c](https://github.com/rudderlabs/rudder-server/commit/be5ce2c5f42cb4cbf016431e6425e3e50a41f5c6))
* webhook integration tests ([#4836](https://github.com/rudderlabs/rudder-server/issues/4836)) ([711fabf](https://github.com/rudderlabs/rudder-server/commit/711fabf2216847cefba867be15cff0447c579dff))

## [1.28.1](https://github.com/rudderlabs/rudder-server/compare/v1.28.0...v1.28.1) (2024-06-21)


### Bug Fixes

* memory leak for clickhouse during loading ([#4829](https://github.com/rudderlabs/rudder-server/issues/4829)) ([7772638](https://github.com/rudderlabs/rudder-server/commit/77726383c8c218af0f9a3de68d19ede7cab8506e))

## [1.28.0](https://github.com/rudderlabs/rudder-server/compare/v1.27.0...v1.28.0) (2024-06-19)


### Features

* onboard klaviyo bulk upload destination ([#4682](https://github.com/rudderlabs/rudder-server/issues/4682)) ([6e92029](https://github.com/rudderlabs/rudder-server/commit/6e92029b7d5cea42cf02b57462ec52feb17c6f77))


### Miscellaneous

* create migration for tracked_user_reports table ([#4804](https://github.com/rudderlabs/rudder-server/issues/4804)) ([24fd6d4](https://github.com/rudderlabs/rudder-server/commit/24fd6d4c3054e481a3b2e32c263a9fc614760384))
* data plane changes for credentials in transformation ([#4715](https://github.com/rudderlabs/rudder-server/issues/4715)) ([2a89bf9](https://github.com/rudderlabs/rudder-server/commit/2a89bf9fd767dba06921a9310f134ca16bb9f7f8))
* fix warehouse integration tests ([#4806](https://github.com/rudderlabs/rudder-server/issues/4806)) ([cb26a0b](https://github.com/rudderlabs/rudder-server/commit/cb26a0bca36f309e148aea5a099a5c711672021e))
* private key support for textArea ([#4815](https://github.com/rudderlabs/rudder-server/issues/4815)) ([a9f99cd](https://github.com/rudderlabs/rudder-server/commit/a9f99cdcdeace59d63bea91e65b251a55c6d55d0))
* rename requestIP to request_ip in payload ([#4809](https://github.com/rudderlabs/rudder-server/issues/4809)) ([f5d6043](https://github.com/rudderlabs/rudder-server/commit/f5d6043915cc1f332499888a6d6c69f6175f33d0))
* sync release v1.27.0 to main branch ([#4797](https://github.com/rudderlabs/rudder-server/issues/4797)) ([d4cd2a4](https://github.com/rudderlabs/rudder-server/commit/d4cd2a41f9473e0fbf4c0ded2967e5baea676b8a))

## [1.27.0](https://github.com/rudderlabs/rudder-server/compare/v1.26.2...v1.27.0) (2024-06-12)


### Features

* snowflake key pair ([#4781](https://github.com/rudderlabs/rudder-server/issues/4781)) ([c64447e](https://github.com/rudderlabs/rudder-server/commit/c64447ee53be6017af21d2678af28e1f0e77520b))
* support custom timezone for date in object storage filenames ([#4785](https://github.com/rudderlabs/rudder-server/issues/4785)) ([f2388e8](https://github.com/rudderlabs/rudder-server/commit/f2388e82a2e08d1517d545e22c5071768673d0bc))


### Bug Fixes

* jobsdb handle: unicode low surrogate must follow a high surrogate ([#4762](https://github.com/rudderlabs/rudder-server/issues/4762)) ([0c5a6d7](https://github.com/rudderlabs/rudder-server/commit/0c5a6d736d566939a0572e0f90848470a0e15ed0))
* partial response handling oauthv2 is enabled ([#4653](https://github.com/rudderlabs/rudder-server/issues/4653)) ([211b421](https://github.com/rudderlabs/rudder-server/commit/211b421e3880281f9ced2754b9053a2202b26d8c))
* trino test ([#4746](https://github.com/rudderlabs/rudder-server/issues/4746)) ([d3cc894](https://github.com/rudderlabs/rudder-server/commit/d3cc89419fb69470ed65f9f981b02fa4bfcb3aea))


### Miscellaneous

* add receivedAt and requestIP in payload [PIPE-1135] ([#4764](https://github.com/rudderlabs/rudder-server/issues/4764)) ([bc595d5](https://github.com/rudderlabs/rudder-server/commit/bc595d55c4cf3f174eed2ef669a9604cd7f8b340))
* add trackingPlanId label in events_processed_total metric ([#4782](https://github.com/rudderlabs/rudder-server/issues/4782)) ([9cfeb60](https://github.com/rudderlabs/rudder-server/commit/9cfeb60e52ae0a78578820df1a4ef15ecb2d3c1a))
* bucket boundaries ([4568777](https://github.com/rudderlabs/rudder-server/commit/4568777aeaf11855de18c2716066f4f24df3c30d))
* categorise semi structured datatype for databricks during missing datatype ([#4771](https://github.com/rudderlabs/rudder-server/issues/4771)) ([b81ee4a](https://github.com/rudderlabs/rudder-server/commit/b81ee4a62373c9d1a17f596181b3d46291113616))
* defining bucket boundaries ([#4744](https://github.com/rudderlabs/rudder-server/issues/4744)) ([4568777](https://github.com/rudderlabs/rudder-server/commit/4568777aeaf11855de18c2716066f4f24df3c30d))
* **deps:** bump the go-deps group across 1 directory with 4 updates ([#4748](https://github.com/rudderlabs/rudder-server/issues/4748)) ([1857735](https://github.com/rudderlabs/rudder-server/commit/18577356b916d17af0d07070b8a69c17b4c598d8))
* **deps:** bump the go-deps group across 1 directory with 5 updates ([#4780](https://github.com/rudderlabs/rudder-server/issues/4780)) ([1ff62ff](https://github.com/rudderlabs/rudder-server/commit/1ff62ff11455076d63d91d45f104b4717db1fe1f))
* **deps:** bump the go-deps group across 1 directory with 5 updates ([#4789](https://github.com/rudderlabs/rudder-server/issues/4789)) ([5a6bccf](https://github.com/rudderlabs/rudder-server/commit/5a6bccfe4c1af82b3442a5a9bcc825cad6f0e758))
* detect tracker not running ([#4792](https://github.com/rudderlabs/rudder-server/issues/4792)) ([4565b1f](https://github.com/rudderlabs/rudder-server/commit/4565b1f3b4cfe2dbccfa5683357cd711932c06cf))
* event lag metric (follow up) ([#4768](https://github.com/rudderlabs/rudder-server/issues/4768)) ([b124ce4](https://github.com/rudderlabs/rudder-server/commit/b124ce43c4b9227babf47ade333ec6e7618b0a01))
* insert requstIP and receivedAt into the payload [PIPE-1134][PIPE-1135] ([#4736](https://github.com/rudderlabs/rudder-server/issues/4736)) ([d9884fd](https://github.com/rudderlabs/rudder-server/commit/d9884fd5c90ae4f701c12aa704da9e42ab88e5a3))
* measure delivery lag in gateway and processor ([#4756](https://github.com/rudderlabs/rudder-server/issues/4756)) ([c8ba6d8](https://github.com/rudderlabs/rudder-server/commit/c8ba6d8baedb18c36342431b84606961bfb40381))
* suggest creation or search for linear ticket ([#4757](https://github.com/rudderlabs/rudder-server/issues/4757)) ([0157b63](https://github.com/rudderlabs/rudder-server/commit/0157b63d87835bf754edc5564ce9b91e8117efc1))
* sync release v1.26.2 to main branch ([#4745](https://github.com/rudderlabs/rudder-server/issues/4745)) ([2246a6f](https://github.com/rudderlabs/rudder-server/commit/2246a6fc474415b9ddeb5fd12bb135e3b17e0bc6))
* upgrade to go1.22.4 and rudder-go-kit ([#4758](https://github.com/rudderlabs/rudder-server/issues/4758)) ([e7d0dec](https://github.com/rudderlabs/rudder-server/commit/e7d0decc66a97453f576c4fe9e4241731cb12ac6))

## [1.26.4](https://github.com/rudderlabs/rudder-server/compare/v1.26.3...v1.26.4) (2024-06-11)


### Miscellaneous

* detect tracker not running ([#4792](https://github.com/rudderlabs/rudder-server/issues/4792)) ([16fecdf](https://github.com/rudderlabs/rudder-server/commit/16fecdfbb657328e9218407ae00880c98801fdcb))

## [1.26.3](https://github.com/rudderlabs/rudder-server/compare/v1.26.2...v1.26.3) (2024-06-06)


### Bug Fixes

* jobsdb handle: unicode low surrogate must follow a high surrogate ([#4762](https://github.com/rudderlabs/rudder-server/issues/4762)) ([4155fa2](https://github.com/rudderlabs/rudder-server/commit/4155fa2bec7142579264973740a8e26d2b2385e0))

## [1.26.2](https://github.com/rudderlabs/rudder-server/compare/v1.26.1...v1.26.2) (2024-05-31)


### Bug Fixes

* populate singular batch with writeKey in internal handler ([#4738](https://github.com/rudderlabs/rudder-server/issues/4738)) ([4ad8318](https://github.com/rudderlabs/rudder-server/commit/4ad831856f0e19f5c81efc1c0df928c3b88e0d8a))
* webhook sources name needs to be lower cased ([#4740](https://github.com/rudderlabs/rudder-server/issues/4740)) ([f3b74a5](https://github.com/rudderlabs/rudder-server/commit/f3b74a542eb6dbb9754b0328408d5e317982930c))

## [1.26.1](https://github.com/rudderlabs/rudder-server/compare/v1.26.0...v1.26.1) (2024-05-30)


### Bug Fixes

* archival to archive everything whenever it is running ([#4728](https://github.com/rudderlabs/rudder-server/issues/4728)) ([a7bc9a0](https://github.com/rudderlabs/rudder-server/commit/a7bc9a0d716d75acc2485fa6ee8eba81c7c44552))

## [1.26.0](https://github.com/rudderlabs/rudder-server/compare/v1.25.0...v1.26.0) (2024-05-30)


### Features

* add json-data type support in redis ([#4633](https://github.com/rudderlabs/rudder-server/issues/4633)) ([73f7275](https://github.com/rudderlabs/rudder-server/commit/73f7275521b33d58a4e3c4437a18a3645d4dd436))
* add sync metadata to sftp destination file path ([#4701](https://github.com/rudderlabs/rudder-server/issues/4701)) ([18fc5f9](https://github.com/rudderlabs/rudder-server/commit/18fc5f9b29ad711c586738434a660d889605d41d))
* enable retry on idle connections for sftp batch router destination ([#4689](https://github.com/rudderlabs/rudder-server/issues/4689)) ([bc5aec1](https://github.com/rudderlabs/rudder-server/commit/bc5aec1e5e63365dec08cbdc60bb9ffd246231d6))
* onboard new destination bing_ads_offline_conversion ([12d3b1a](https://github.com/rudderlabs/rudder-server/commit/12d3b1a8411bcb9b4fd85db60947d4d567316f85))
* onboard new destination bing_ads_offline_conversion destination ([#4674](https://github.com/rudderlabs/rudder-server/issues/4674)) ([c3563af](https://github.com/rudderlabs/rudder-server/commit/c3563afefbe885d3f2c97e90495e83d6c7583213))


### Bug Fixes

* error handling in marketo bulk upload ([#4666](https://github.com/rudderlabs/rudder-server/issues/4666)) ([5090a8d](https://github.com/rudderlabs/rudder-server/commit/5090a8d25614626a36633a7cf4bb5958897c0b3a))
* file create mode change ([a3ee956](https://github.com/rudderlabs/rudder-server/commit/a3ee9567f9da0c329a14e9cf885b6a2923df508c))
* handle utf8 invalid errors ([#4717](https://github.com/rudderlabs/rudder-server/issues/4717)) ([ae3388c](https://github.com/rudderlabs/rudder-server/commit/ae3388c8c2148db3bb7b0b96c3d559eb4c41cce7))
* invalid byte sequence UTF-8 ([#4724](https://github.com/rudderlabs/rudder-server/issues/4724)) ([b614ffb](https://github.com/rudderlabs/rudder-server/commit/b614ffb8c9e25200bdc217d2ab41eaf665cb0c29))
* job_id to jobId ([1284dc0](https://github.com/rudderlabs/rudder-server/commit/1284dc05fb39e023d72d43d0287314a627a4c124))
* removed extra comment ([3cc8ef6](https://github.com/rudderlabs/rudder-server/commit/3cc8ef64d44e6144aec2e6bb752db729a1645cf7))
* router processing error ([#4687](https://github.com/rudderlabs/rudder-server/issues/4687)) ([e2aa86c](https://github.com/rudderlabs/rudder-server/commit/e2aa86c0122b48e94701e978efbd1cf2a60b86c5))
* source payloads with query params to be allowed without body ([#4677](https://github.com/rudderlabs/rudder-server/issues/4677)) ([affd6bc](https://github.com/rudderlabs/rudder-server/commit/affd6bcafa60e071b3252901241fafc71d5d64ce))
* test cases ([2da6605](https://github.com/rudderlabs/rudder-server/commit/2da66058457610a803c6420c27643161241c3a12))
* test cases using should not in case of err ([0c04207](https://github.com/rudderlabs/rudder-server/commit/0c042071e5308468230df9386e0249fba575aa10))
* validation error ([462ceef](https://github.com/rudderlabs/rudder-server/commit/462ceef573e0e67e1c14f479196774e9d261952c))
* warehouse tests ([#4694](https://github.com/rudderlabs/rudder-server/issues/4694)) ([6db2c1a](https://github.com/rudderlabs/rudder-server/commit/6db2c1a4d8ea39ba061337481b6ede661fef5e61))


### Miscellaneous

* action for automatically creating sync to main pr after a release ([c5705bd](https://github.com/rudderlabs/rudder-server/commit/c5705bd4cacaac3b79b218ebe3c6b2b90b6ace80))
* action for automatically creating sync to main pr after a release ([#4698](https://github.com/rudderlabs/rudder-server/issues/4698)) ([b5cd9bd](https://github.com/rudderlabs/rudder-server/commit/b5cd9bdca8c667a1b0b65724ddf2e9f4c9c04395))
* add destName to metadata ([91958c5](https://github.com/rudderlabs/rudder-server/commit/91958c503a48338a8baf22bbf28d222f753a1728))
* add destName to metadata ([#4686](https://github.com/rudderlabs/rudder-server/issues/4686)) ([1c76338](https://github.com/rudderlabs/rudder-server/commit/1c76338cdf4ce5165a630ce51252bd0f4223276f))
* address comments ([97b88e6](https://github.com/rudderlabs/rudder-server/commit/97b88e65f0a822c0b62082afea1813cc6a4f5f76))
* address comments+1 ([0296c64](https://github.com/rudderlabs/rudder-server/commit/0296c64673d3bf38f85a6e28c4fc712203036db6))
* avoid sending warehouseID in stats ([#4667](https://github.com/rudderlabs/rudder-server/issues/4667)) ([51e3e4e](https://github.com/rudderlabs/rudder-server/commit/51e3e4e2786ce087c302fd0bc7ac1c820a8f2a63))
* bindads token code ([53ec0be](https://github.com/rudderlabs/rudder-server/commit/53ec0be85ac674389b996cbc97f2544fc94bd934))
* **deps:** bump github.com/sony/gobreaker from 0.5.0 to 1.0.0 ([#4696](https://github.com/rudderlabs/rudder-server/issues/4696)) ([96a0180](https://github.com/rudderlabs/rudder-server/commit/96a018036c3760f3dd4372e9dc2b2eef08468dde))
* **deps:** bump golangci/golangci-lint-action from 5 to 6 ([#4663](https://github.com/rudderlabs/rudder-server/issues/4663)) ([5d54fc5](https://github.com/rudderlabs/rudder-server/commit/5d54fc5b4d935f3a924023b35010e82d46e4c61f))
* **deps:** bump golangci/golangci-lint-action from 5 to 6 (https://github.com/rudderlabs/rudder-server/pull/4663) ([bd1f61a](https://github.com/rudderlabs/rudder-server/commit/bd1f61a960d37b0182d6a08464cd96a1431de150))
* **deps:** bump the go-deps group across 1 directory with 24 updates ([#4690](https://github.com/rudderlabs/rudder-server/issues/4690)) ([1393cdb](https://github.com/rudderlabs/rudder-server/commit/1393cdb72693847dccbe0a02772af6d582492a96))
* disable event name tracking for retl connections ([#4661](https://github.com/rudderlabs/rudder-server/issues/4661)) ([be306e3](https://github.com/rudderlabs/rudder-server/commit/be306e3bd1526146053b22e1aa24ddd1dbd96563))
* fix lint errors ([dc8f105](https://github.com/rudderlabs/rudder-server/commit/dc8f105cfbb7fc79312860e7963e7a31fdcb56ac))
* get processor namespace, instanceID during setup ([#4718](https://github.com/rudderlabs/rudder-server/issues/4718)) ([877015e](https://github.com/rudderlabs/rudder-server/commit/877015e152f9ec2cbc65c7bda9556d630b290b19))
* reducing metrics cardinality ([#4662](https://github.com/rudderlabs/rudder-server/issues/4662)) ([565cfbe](https://github.com/rudderlabs/rudder-server/commit/565cfbe0baaaf4b07d68644d95b4922d3e7aeeb9))
* reducing metrics cardinality (https://github.com/rudderlabs/rudder-server/pull/4662) ([bd1f61a](https://github.com/rudderlabs/rudder-server/commit/bd1f61a960d37b0182d6a08464cd96a1431de150))
* remove jobsdb backup ([#4711](https://github.com/rudderlabs/rudder-server/issues/4711)) ([ba94ed4](https://github.com/rudderlabs/rudder-server/commit/ba94ed40e733a8c92c3d0fef511460dd9310e03b))
* **tooling:** add go vuln and tidy tool packages ([#4705](https://github.com/rudderlabs/rudder-server/issues/4705)) ([99d085d](https://github.com/rudderlabs/rudder-server/commit/99d085d92fc0c61f10c50299c52c209430899c6e))
* update bingads_test.go ([46407bc](https://github.com/rudderlabs/rudder-server/commit/46407bc34ce213f4f880f4623040144517ee91fc))
* use json-iterator in backend config cache ([#4704](https://github.com/rudderlabs/rudder-server/issues/4704)) ([f6001ea](https://github.com/rudderlabs/rudder-server/commit/f6001ea8b67e8106a3f5b62310a332b0249dc8d5))
* use jsoniter in warehouse slave ([#4693](https://github.com/rudderlabs/rudder-server/issues/4693)) ([6a90d73](https://github.com/rudderlabs/rudder-server/commit/6a90d73c1f5c04caf4a00196077bdd8e47590a76))
* use jsoniter.ConfigCompatibleWithStandardLibrary ([#4700](https://github.com/rudderlabs/rudder-server/issues/4700)) ([a274f6b](https://github.com/rudderlabs/rudder-server/commit/a274f6b6fcaa7d0a1141d9a9747798cb39f64468))
* use uuid for archival files to avoid conflicts (https://github.com/rudderlabs/rudder-server/pull/4631) ([bd1f61a](https://github.com/rudderlabs/rudder-server/commit/bd1f61a960d37b0182d6a08464cd96a1431de150))

## [1.25.0](https://github.com/rudderlabs/rudder-server/compare/v1.24.0...v1.25.0) (2024-05-06)


### Features

* monitor warehouse databases ([#4619](https://github.com/rudderlabs/rudder-server/issues/4619)) ([e550a11](https://github.com/rudderlabs/rudder-server/commit/e550a11049256e3fd755979bab0d58f0fc597391))
* onboard new generic destination sftp ([#4601](https://github.com/rudderlabs/rudder-server/issues/4601)) ([c6a28bb](https://github.com/rudderlabs/rudder-server/commit/c6a28bbdc804727467de967a9fd8d89d0d9219e0))
* onboard Yandex Metrica Offline Events destination ([#4534](https://github.com/rudderlabs/rudder-server/issues/4534)) ([904d8fb](https://github.com/rudderlabs/rudder-server/commit/904d8fbec48db3bd4d9a1e393e09177ad0e9a8e3))


### Miscellaneous

* add support for live events in internal batch endpoint ([#4627](https://github.com/rudderlabs/rudder-server/issues/4627)) ([26ecd98](https://github.com/rudderlabs/rudder-server/commit/26ecd98ecfe7093236471c40e5af4496db7b0096))
* cleanup *jobsdb.Handle.checkIfFullDSInTx(...) ([#4634](https://github.com/rudderlabs/rudder-server/issues/4634)) ([c64dd3a](https://github.com/rudderlabs/rudder-server/commit/c64dd3a8ddc641a0dbfa2c13a08a262df9ab120d))
* **deps:** bump golangci/golangci-lint-action from 4 to 5 ([#4620](https://github.com/rudderlabs/rudder-server/issues/4620)) ([566f430](https://github.com/rudderlabs/rudder-server/commit/566f4306a5bb19fce21f92d13d81a0d193d7cbe2))
* release 1.24.0 ([#4617](https://github.com/rudderlabs/rudder-server/issues/4617)) ([#4625](https://github.com/rudderlabs/rudder-server/issues/4625)) ([581d5aa](https://github.com/rudderlabs/rudder-server/commit/581d5aa9c84fd0e8508e3f68ec3a211d380e9f9f))
* remove composite indices on rt, batch_rt ([#4632](https://github.com/rudderlabs/rudder-server/issues/4632)) ([8828cc2](https://github.com/rudderlabs/rudder-server/commit/8828cc2959fa38c8b67acb8f3e305fd237a2b7fb))

## [1.24.0](https://github.com/rudderlabs/rudder-server/compare/v1.23.0...v1.24.0) (2024-04-25)


### Features

* adaptations of additional helpers packages from go-kit ([#4562](https://github.com/rudderlabs/rudder-server/issues/4562)) ([3deadee](https://github.com/rudderlabs/rudder-server/commit/3deadeeeda154e591ee339454fbf7465070632e2))
* adapting to helpers in go-kit ([#4560](https://github.com/rudderlabs/rudder-server/issues/4560)) ([3c515dd](https://github.com/rudderlabs/rudder-server/commit/3c515dd209230a65fce122da70cfdc0f3245e86e))
* additional of some helpers fot go-kit ([3c515dd](https://github.com/rudderlabs/rudder-server/commit/3c515dd209230a65fce122da70cfdc0f3245e86e))
* append only tables for redshift ([#4596](https://github.com/rudderlabs/rudder-server/issues/4596)) ([9a89780](https://github.com/rudderlabs/rudder-server/commit/9a89780f226f5d81b71e8d2e0a887bba971083fe))
* introduce tx idle timeout in Postgres connections ([#4598](https://github.com/rudderlabs/rudder-server/issues/4598)) ([043b4c2](https://github.com/rudderlabs/rudder-server/commit/043b4c2212090148291e49f5bd3d8aa35f683c65))


### Bug Fixes

* actions cancelling on push to master ([#4578](https://github.com/rudderlabs/rudder-server/issues/4578)) ([c47bd91](https://github.com/rudderlabs/rudder-server/commit/c47bd91fa0742e3009aad04a8e37a8080a16359d))
* correctly quote connection on subscription creation ([#4606](https://github.com/rudderlabs/rudder-server/issues/4606)) ([ef35f90](https://github.com/rudderlabs/rudder-server/commit/ef35f9036cad80ce5fb562c34fea095090a93b1a))
* ever increasing idle http connections while fetching transformer features ([#4594](https://github.com/rudderlabs/rudder-server/issues/4594)) ([a44f92e](https://github.com/rudderlabs/rudder-server/commit/a44f92ea13624bc241dbf018aadff1acb14d8dc2))
* health endpoint backwards compatibility ([#4614](https://github.com/rudderlabs/rudder-server/issues/4614)) ([87a2dfa](https://github.com/rudderlabs/rudder-server/commit/87a2dfa14e3847bfa05c19ffd957643f3dd8c5b5))
* update to check for supported scopes for OAuth destinations ([#4585](https://github.com/rudderlabs/rudder-server/issues/4585)) ([f1a8b8c](https://github.com/rudderlabs/rudder-server/commit/f1a8b8c808d2a1faebc868635bc502d51f101f4b))


### Miscellaneous

* adapt internal endpoint to ingest msg in new format ([#4587](https://github.com/rudderlabs/rudder-server/issues/4587)) ([e7d034c](https://github.com/rudderlabs/rudder-server/commit/e7d034c280ee2db11202f307c5b3e85fc7afc9e0))
* add error logs for oauthv2 errors ([#4608](https://github.com/rudderlabs/rudder-server/issues/4608)) ([ba98beb](https://github.com/rudderlabs/rudder-server/commit/ba98bebe5f48739434f6406b3428365763c20a4e))
* add sourceCategory label to event_delivery_time metric ([#4569](https://github.com/rudderlabs/rudder-server/issues/4569)) ([1a5da41](https://github.com/rudderlabs/rudder-server/commit/1a5da41a005ce6e0c836dc6dc83b6842dbab9b3e))
* configure histogram buckets and add sourceId label on event_delivery_time metric ([#4559](https://github.com/rudderlabs/rudder-server/issues/4559)) ([be5d501](https://github.com/rudderlabs/rudder-server/commit/be5d5015a136ba46252116b8a33875f4f5ae579b))
* **deps:** bump github.com/rudderlabs/rudder-go-kit from 0.23.3 to 0.25.0 ([#4565](https://github.com/rudderlabs/rudder-server/issues/4565)) ([d7e9a9e](https://github.com/rudderlabs/rudder-server/commit/d7e9a9ec20b1f711776dcf6bd9105767597de66a))
* **deps:** bump google.golang.org/grpc from 1.62.1 to 1.63.0 ([#4544](https://github.com/rudderlabs/rudder-server/issues/4544)) ([e738a20](https://github.com/rudderlabs/rudder-server/commit/e738a204f85298dc90174910f28961be9e6f9520))
* **deps:** bump the go-deps group across 1 directory with 3 updates ([#4602](https://github.com/rudderlabs/rudder-server/issues/4602)) ([5f9dd27](https://github.com/rudderlabs/rudder-server/commit/5f9dd27bd368e280a6cbfc1f651a0b2298b795a4))
* **deps:** bump the go-deps group across 1 directory with 8 updates ([#4595](https://github.com/rudderlabs/rudder-server/issues/4595)) ([c7398de](https://github.com/rudderlabs/rudder-server/commit/c7398deb820ad4a1f0f51d3d150f36cd5426b80c))
* **deps:** bump the go-deps group with 2 updates ([#4580](https://github.com/rudderlabs/rudder-server/issues/4580)) ([a9e94b1](https://github.com/rudderlabs/rudder-server/commit/a9e94b1337ae35a691644e0e7e7de500bbdd851e))
* **deps:** bump the go-deps group with 5 updates ([#4577](https://github.com/rudderlabs/rudder-server/issues/4577)) ([72d63ea](https://github.com/rudderlabs/rudder-server/commit/72d63eae0d6429ef5974ac49672ab8463703d2d7))
* group minor, patch dependabot updates ([#4576](https://github.com/rudderlabs/rudder-server/issues/4576)) ([c5d1943](https://github.com/rudderlabs/rudder-server/commit/c5d19430495df6b68411e09829052661f2381057))
* log config init errors using exposed methods ([#4541](https://github.com/rudderlabs/rudder-server/issues/4541)) ([ac14cdb](https://github.com/rudderlabs/rudder-server/commit/ac14cdbbf174ce933edde1fdce759ed7bce00956))
* merge release 1.23.0 in main branch ([#4558](https://github.com/rudderlabs/rudder-server/issues/4558)) ([6d5be81](https://github.com/rudderlabs/rudder-server/commit/6d5be817c9f4854caab83a6a517ae136d0418c94))
* merge release 1.23.0 in main branch ([#4604](https://github.com/rudderlabs/rudder-server/issues/4604)) ([fb6737c](https://github.com/rudderlabs/rudder-server/commit/fb6737c21c9f5c42d072cba5b5d49f52cdae449e))
* refactor onConfigDataEvent ([#4540](https://github.com/rudderlabs/rudder-server/issues/4540)) ([88ebb15](https://github.com/rudderlabs/rudder-server/commit/88ebb15d783cbc679c120454d61a3d35b03007f8))
* release 1.23.0 ([#4557](https://github.com/rudderlabs/rudder-server/issues/4557)) ([6d5be81](https://github.com/rudderlabs/rudder-server/commit/6d5be817c9f4854caab83a6a517ae136d0418c94))
* remove recovery module ([#4584](https://github.com/rudderlabs/rudder-server/issues/4584)) ([5c15c7e](https://github.com/rudderlabs/rudder-server/commit/5c15c7e8649c74b71eefbaff67713f633a8141a6))
* remove unused code ([#4579](https://github.com/rudderlabs/rudder-server/issues/4579)) ([c41ae57](https://github.com/rudderlabs/rudder-server/commit/c41ae5703f6631b102cd09db50108d0291c6bb3f))
* revert "feat: adapting to helpers in go-kit" ([#4561](https://github.com/rudderlabs/rudder-server/issues/4561)) ([03eb2ab](https://github.com/rudderlabs/rudder-server/commit/03eb2ab67614447197fd536a4c8194bdb29c085b))
* workflow concurrency=1 ([#4573](https://github.com/rudderlabs/rudder-server/issues/4573)) ([3555d1f](https://github.com/rudderlabs/rudder-server/commit/3555d1f5315a631258c3fe205dadc4d4f85c49b0))

## [1.23.0](https://github.com/rudderlabs/rudder-server/compare/v1.22.0...v1.23.0) (2024-04-08)


### Features

* add support to build arm64 image ([#4467](https://github.com/rudderlabs/rudder-server/issues/4467)) ([d1cf2c2](https://github.com/rudderlabs/rudder-server/commit/d1cf2c2a3dc70f67d829c3f2d5eed29abfe0bc33))
* optimise reporting module queries  ([#4472](https://github.com/rudderlabs/rudder-server/issues/4472)) ([0da9f28](https://github.com/rudderlabs/rudder-server/commit/0da9f28a25ad278d1316e4edb495d85edf14bf37))
* update oauth module in server to interceptor pattern ([#4329](https://github.com/rudderlabs/rudder-server/issues/4329)) ([e154286](https://github.com/rudderlabs/rudder-server/commit/e1542864341b2e9819c64f72399ce1ca4e31364b))


### Bug Fixes

* filter success events before sending it to error reporting table ([6b2e957](https://github.com/rudderlabs/rudder-server/commit/6b2e957bce60283a7c36bf808160a7edd9cc719f))
* filter success events before sending it to error reporting table ([#4505](https://github.com/rudderlabs/rudder-server/issues/4505)) ([1961019](https://github.com/rudderlabs/rudder-server/commit/19610195bc1f026b2ac4cb54d79fc7cbfb3dc746))
* health check for ssh server ([#4551](https://github.com/rudderlabs/rudder-server/issues/4551)) ([4c512bf](https://github.com/rudderlabs/rudder-server/commit/4c512bf340aeffca458bbfdd203c23bfa7b3f7a3))
* lint issues ([559d701](https://github.com/rudderlabs/rudder-server/commit/559d701a931c83e6750fc0692c8619addbdfa363))
* optimise WH Syncs page query ([#4507](https://github.com/rudderlabs/rudder-server/issues/4507)) ([edf8624](https://github.com/rudderlabs/rudder-server/commit/edf8624052c275dca67d221e37b3dc08e21bcc17))
* robust dangling table deletion during recovery ([#4519](https://github.com/rudderlabs/rudder-server/issues/4519)) ([6ea8ff3](https://github.com/rudderlabs/rudder-server/commit/6ea8ff3a5e6168ef6b288239c76dd109b21b8fc4))
* terminate goroutines if reporting mainLoop panics ([#4457](https://github.com/rudderlabs/rudder-server/issues/4457)) ([2c46967](https://github.com/rudderlabs/rudder-server/commit/2c469676b70415a598cf7909fcab3d0b05f7977c))


### Miscellaneous

* added integration test for config BE un-availability ([#4473](https://github.com/rudderlabs/rudder-server/issues/4473)) ([b88fdf2](https://github.com/rudderlabs/rudder-server/commit/b88fdf27068356eb2ace5c0bf3ab52ab83b4c493))
* addressing minor comment ([1bf68b4](https://github.com/rudderlabs/rudder-server/commit/1bf68b4cd96edf8cb3dcb31a273835dbb4a90818))
* code review changes ([d757132](https://github.com/rudderlabs/rudder-server/commit/d757132ecad5b92335683b2661d1e643df99266d))
* code review changes ([cd9a37f](https://github.com/rudderlabs/rudder-server/commit/cd9a37f30457f1091da86ca6d968c47d34c0ab5c))
* code review changes ([915a697](https://github.com/rudderlabs/rudder-server/commit/915a69795f70fb71750fb12ce4ed1975c58ce664))
* **deps:** bump cloud.google.com/go/bigquery from 1.59.1 to 1.60.0 ([#4531](https://github.com/rudderlabs/rudder-server/issues/4531)) ([7dbd0a2](https://github.com/rudderlabs/rudder-server/commit/7dbd0a2f83e54838830ae22050d7ded7ec46908b))
* **deps:** bump cloud.google.com/go/pubsub from 1.36.1 to 1.37.0 ([#4545](https://github.com/rudderlabs/rudder-server/issues/4545)) ([352647b](https://github.com/rudderlabs/rudder-server/commit/352647bc1fb299a7e6ec720061b598ebec714671))
* **deps:** bump docker/login-action from 2.1.0 to 3.1.0 ([#4543](https://github.com/rudderlabs/rudder-server/issues/4543)) ([f3a550f](https://github.com/rudderlabs/rudder-server/commit/f3a550f67907eb321568d1bdc2dfc5b4af269f8f))
* **deps:** bump docker/setup-buildx-action from 2 to 3 ([#4542](https://github.com/rudderlabs/rudder-server/issues/4542)) ([c02d0b2](https://github.com/rudderlabs/rudder-server/commit/c02d0b2d21eca7810b84cac8bd5d22a62666062e))
* **deps:** bump github.com/apache/pulsar-client-go from 0.12.0 to 0.12.1 ([#4493](https://github.com/rudderlabs/rudder-server/issues/4493)) ([f51b714](https://github.com/rudderlabs/rudder-server/commit/f51b714134b8b214b2036ca65c95740d02e1d8ab))
* **deps:** bump github.com/aws/aws-sdk-go from 1.50.38 to 1.51.6 ([#4518](https://github.com/rudderlabs/rudder-server/issues/4518)) ([66342e6](https://github.com/rudderlabs/rudder-server/commit/66342e635825f5154b4793a6e108e692f8ff25ae))
* **deps:** bump github.com/bugsnag/bugsnag-go/v2 from 2.3.0 to 2.3.1 ([#4530](https://github.com/rudderlabs/rudder-server/issues/4530)) ([0987a20](https://github.com/rudderlabs/rudder-server/commit/0987a2016afe07153c08139a73e09670ed2c27a2))
* **deps:** bump github.com/gomodule/redigo from 1.8.9 to 1.9.2 ([#4494](https://github.com/rudderlabs/rudder-server/issues/4494)) ([3c8ed38](https://github.com/rudderlabs/rudder-server/commit/3c8ed38bbfbaa0b2932a3f42f18bb82b161f2806))
* **deps:** bump github.com/marcboeker/go-duckdb from 1.6.1 to 1.6.2 ([#4529](https://github.com/rudderlabs/rudder-server/issues/4529)) ([c756d2f](https://github.com/rudderlabs/rudder-server/commit/c756d2f2e333f52fbae3cb9b71c06d9550bc5812))
* **deps:** bump github.com/onsi/ginkgo/v2 from 2.15.0 to 2.17.1 ([#4532](https://github.com/rudderlabs/rudder-server/issues/4532)) ([5f2e0e6](https://github.com/rudderlabs/rudder-server/commit/5f2e0e6b6bcb733dfe1958f2dd2bd6d5afb3ae69))
* **deps:** bump github.com/onsi/gomega from 1.31.1 to 1.32.0 ([#4522](https://github.com/rudderlabs/rudder-server/issues/4522)) ([d3f9970](https://github.com/rudderlabs/rudder-server/commit/d3f99702e92f62e80d8bd06f9456bee23ff9aa2b))
* **deps:** bump github.com/redis/go-redis/v9 from 9.4.0 to 9.5.1 ([#4485](https://github.com/rudderlabs/rudder-server/issues/4485)) ([31f368b](https://github.com/rudderlabs/rudder-server/commit/31f368b70e67d7867d8e800176317bd17d93a02e))
* **deps:** bump github.com/rudderlabs/rudder-go-kit from 0.23.2 to 0.23.3 ([#4533](https://github.com/rudderlabs/rudder-server/issues/4533)) ([a8aa5ed](https://github.com/rudderlabs/rudder-server/commit/a8aa5edfd8b4e4357724ab76f1faad2bf3816b94))
* **deps:** bump github.com/snowflakedb/gosnowflake from 1.8.0 to 1.9.0 ([#4527](https://github.com/rudderlabs/rudder-server/issues/4527)) ([1197b6d](https://github.com/rudderlabs/rudder-server/commit/1197b6de2e77fd1f6a4ee26fd4a48b1f13a73faf))
* **deps:** bump go.etcd.io/etcd/api/v3 from 3.5.12 to 3.5.13 ([#4548](https://github.com/rudderlabs/rudder-server/issues/4548)) ([b8cab35](https://github.com/rudderlabs/rudder-server/commit/b8cab35ee5ba597a71752aa06f2d164872e7a8b3))
* **deps:** bump google.golang.org/api from 0.167.0 to 0.172.0 ([#4528](https://github.com/rudderlabs/rudder-server/issues/4528)) ([d06d711](https://github.com/rudderlabs/rudder-server/commit/d06d7112f811d7bec6c64981ea838f5aacd55c70))
* disable IPv6 as temp fix for port conflict in our tests ([#4523](https://github.com/rudderlabs/rudder-server/issues/4523)) ([b98f747](https://github.com/rudderlabs/rudder-server/commit/b98f747c83c1c88a06c084c9402aa3f978046a06))
* fetch pileup counts concurrently ([#4517](https://github.com/rudderlabs/rudder-server/issues/4517)) ([f27a0f9](https://github.com/rudderlabs/rudder-server/commit/f27a0f9a7f11e670ec18d9c5fb79a349328c4053))
* lint fixes ([c934ee7](https://github.com/rudderlabs/rudder-server/commit/c934ee70fdeec6b1bfa2e463d2ecedb5100ab523))
* lint issues fix ([37686c6](https://github.com/rudderlabs/rudder-server/commit/37686c6ee2fb3fe787a417db644a26b677409f63))
* merge 1.22.0 release to master ([#4503](https://github.com/rudderlabs/rudder-server/issues/4503)) ([ee993e3](https://github.com/rudderlabs/rudder-server/commit/ee993e3fef5191e0c2137eec4f6986afd8bed777))
* remove rudder id from internal batch endpoint ([#4549](https://github.com/rudderlabs/rudder-server/issues/4549)) ([889e33f](https://github.com/rudderlabs/rudder-server/commit/889e33f2c966393e3e7dc904e5d9c8e90caa1965))
* retry cron tracker with backoff ([#4526](https://github.com/rudderlabs/rudder-server/issues/4526)) ([2428c80](https://github.com/rudderlabs/rudder-server/commit/2428c808da76b12b5d277f78fecdafc3249743a3))
* script to migrate old backup files to new format ([#4397](https://github.com/rudderlabs/rudder-server/issues/4397)) ([abdb873](https://github.com/rudderlabs/rudder-server/commit/abdb873d05afb17661f6291aef8466a0c28ca1b4))
* upgrade to go version 1.22.1 and tools ([#4521](https://github.com/rudderlabs/rudder-server/issues/4521)) ([a705299](https://github.com/rudderlabs/rudder-server/commit/a705299f3c2c5f26ff2412634b20bff5bab2f2e7))
* version handler cleanup ([#4496](https://github.com/rudderlabs/rudder-server/issues/4496)) ([8ef80d1](https://github.com/rudderlabs/rudder-server/commit/8ef80d127fcbf120bc10659bbd35cb227fbb1813))

## [1.22.1](https://github.com/rudderlabs/rudder-server/compare/v1.22.0...v1.22.1) (2024-03-20)


### Bug Fixes

* optimise WH Syncs page query ([#4507](https://github.com/rudderlabs/rudder-server/issues/4507)) ([e0de4b3](https://github.com/rudderlabs/rudder-server/commit/e0de4b3e8390a6541d3f2c5d8eac8144349ce766))

## [1.22.0](https://github.com/rudderlabs/rudder-server/compare/v1.21.1...v1.22.0) (2024-03-19)


### Bug Fixes

* decrease async destination pending events ([229e9d3](https://github.com/rudderlabs/rudder-server/commit/229e9d3bd4670051822effccb67337defc270daf))
* destType issue in eloqua stats ([#4475](https://github.com/rudderlabs/rudder-server/issues/4475)) ([229e9d3](https://github.com/rudderlabs/rudder-server/commit/229e9d3bd4670051822effccb67337defc270daf))
* **eloqua:** destType issue ([229e9d3](https://github.com/rudderlabs/rudder-server/commit/229e9d3bd4670051822effccb67337defc270daf))
* too many connections in router transform ([#4492](https://github.com/rudderlabs/rudder-server/issues/4492)) ([3da9179](https://github.com/rudderlabs/rudder-server/commit/3da917936c77316f24c335f8f4d5d26810d44b73))


### Miscellaneous

* **deps:** bump github.com/bugsnag/bugsnag-go/v2 from 2.2.1 to 2.3.0 ([229e9d3](https://github.com/rudderlabs/rudder-server/commit/229e9d3bd4670051822effccb67337defc270daf))
* **deps:** bump github.com/marcboeker/go-duckdb from 1.5.6 to 1.6.1 ([#4469](https://github.com/rudderlabs/rudder-server/issues/4469)) ([229e9d3](https://github.com/rudderlabs/rudder-server/commit/229e9d3bd4670051822effccb67337defc270daf))
* **deps:** bump github.com/marcboeker/go-duckdb from 1.5.6 to 1.6.1 ([#4469](https://github.com/rudderlabs/rudder-server/issues/4469)) ([5438a85](https://github.com/rudderlabs/rudder-server/commit/5438a857e1868fce728dcab5ed3bc11614dcfef7))
* **deps:** bump github.com/prometheus/client_model from 0.5.0 to 0.6.0 ([229e9d3](https://github.com/rudderlabs/rudder-server/commit/229e9d3bd4670051822effccb67337defc270daf))
* **deps:** bump github.com/prometheus/client_model from 0.5.0 to 0.6.0 ([#4448](https://github.com/rudderlabs/rudder-server/issues/4448)) ([229e9d3](https://github.com/rudderlabs/rudder-server/commit/229e9d3bd4670051822effccb67337defc270daf))
* **deps:** bump github.com/tidwall/gjson from 1.17.0 to 1.17.1 ([229e9d3](https://github.com/rudderlabs/rudder-server/commit/229e9d3bd4670051822effccb67337defc270daf))
* **deps:** bump github.com/tidwall/gjson from 1.17.0 to 1.17.1 ([#4449](https://github.com/rudderlabs/rudder-server/issues/4449)) ([229e9d3](https://github.com/rudderlabs/rudder-server/commit/229e9d3bd4670051822effccb67337defc270daf))
* **deps:** bump google.golang.org/grpc from 1.61.0 to 1.62.1 ([#4454](https://github.com/rudderlabs/rudder-server/issues/4454)) ([6baa913](https://github.com/rudderlabs/rudder-server/commit/6baa913423408cd90e37367dda1458d474330704))
* **deps:** bump google.golang.org/protobuf from 1.32.0 to 1.33.0 ([#4474](https://github.com/rudderlabs/rudder-server/issues/4474)) ([229e9d3](https://github.com/rudderlabs/rudder-server/commit/229e9d3bd4670051822effccb67337defc270daf))
* **deps:** bump google.golang.org/protobuf from 1.32.0 to 1.33.0 ([#4474](https://github.com/rudderlabs/rudder-server/issues/4474)) ([66dcdb6](https://github.com/rudderlabs/rudder-server/commit/66dcdb6556882ce95b75b56c08380b2ef24eed91))
* fix databricks merge query ([#4471](https://github.com/rudderlabs/rudder-server/issues/4471)) ([b17cd48](https://github.com/rudderlabs/rudder-server/commit/b17cd48c6f3eb8956e1f4b7539f6d933789dfb8b))
* forcing major release  1.22.0 ([2065907](https://github.com/rudderlabs/rudder-server/commit/20659072faf67e8a526d4a7abda75f5ab0a736fc))
* go-kit bump 0.20.2 -&gt; 0.23.2 ([#4459](https://github.com/rudderlabs/rudder-server/issues/4459)) ([f4185e2](https://github.com/rudderlabs/rudder-server/commit/f4185e29d03aeaf4353d06b78fa39b5f2ba98a19))
* sending blank event to event schemas ([#4484](https://github.com/rudderlabs/rudder-server/issues/4484)) ([858c251](https://github.com/rudderlabs/rudder-server/commit/858c251aaf0b8ea313beaa6f351b1b2c59e6c1dc))
* vacuum reports table when size &gt; 5GB ([229e9d3](https://github.com/rudderlabs/rudder-server/commit/229e9d3bd4670051822effccb67337defc270daf))

## [1.21.1](https://github.com/rudderlabs/rudder-server/compare/v1.21.0...v1.21.1) (2024-03-14)


### Bug Fixes

* always look for list item error for bingads audience ([#4430](https://github.com/rudderlabs/rudder-server/issues/4430)) ([b9a02e9](https://github.com/rudderlabs/rudder-server/commit/b9a02e9696ea497c6660cf8bd1e0737e8cdf1b82))

## [1.21.0](https://github.com/rudderlabs/rudder-server/compare/v1.20.0...v1.21.0) (2024-03-06)


### Features

* internal batch endpoint ([#4394](https://github.com/rudderlabs/rudder-server/issues/4394)) ([3f87930](https://github.com/rudderlabs/rudder-server/commit/3f879308aa17f56a77c0e3d116ee0d371e00c716))
* openAPI spec for rudder-server ([#4376](https://github.com/rudderlabs/rudder-server/issues/4376)) ([a606282](https://github.com/rudderlabs/rudder-server/commit/a606282a259f6df794f4f8726cb0051ba7aba5fd))
* toggle event ordering for workspace/destination ([#4278](https://github.com/rudderlabs/rudder-server/issues/4278)) ([3d43b69](https://github.com/rudderlabs/rudder-server/commit/3d43b69c25cea04f4e3ef83b89a3b1ea616f326b))


### Bug Fixes

* dontbatch-not-persisted ([f13b550](https://github.com/rudderlabs/rudder-server/commit/f13b5500064ad55b94a49eddaba60e1e111b8570))
* empty customVal in rt tables ([#4437](https://github.com/rudderlabs/rudder-server/issues/4437)) ([5abe242](https://github.com/rudderlabs/rudder-server/commit/5abe242ff8edf66e396f058ae556d1518159a236))
* enable archiver for use rudder storage for dtaging file entries ([#4433](https://github.com/rudderlabs/rudder-server/issues/4433)) ([ea78ee5](https://github.com/rudderlabs/rudder-server/commit/ea78ee5361091b924a38af2adf4ace4c7140069d))
* send throttling rate limit per second ([#4419](https://github.com/rudderlabs/rudder-server/issues/4419)) ([3501578](https://github.com/rudderlabs/rudder-server/commit/3501578874672ff21d4c0e5d01d72f6e8ffd46fb))
* wrong processor out of order stats ([#4426](https://github.com/rudderlabs/rudder-server/issues/4426)) ([00b43d7](https://github.com/rudderlabs/rudder-server/commit/00b43d793da9b23abb9fbca6e6c43ce062c74fe3))


### Miscellaneous

* **deps:** bump github.com/aws/aws-sdk-go from 1.50.13 to 1.50.23 ([#4412](https://github.com/rudderlabs/rudder-server/issues/4412)) ([019b128](https://github.com/rudderlabs/rudder-server/commit/019b128d225f39c3d701401cac92e246628f5288))
* **deps:** bump github.com/aws/aws-sdk-go from 1.50.23 to 1.50.29 ([#4438](https://github.com/rudderlabs/rudder-server/issues/4438)) ([8886f17](https://github.com/rudderlabs/rudder-server/commit/8886f1759a829125ce7719f222e10c956e206cba))
* **deps:** bump github.com/bugsnag/bugsnag-go/v2 from 2.2.0 to 2.2.1 ([#4422](https://github.com/rudderlabs/rudder-server/issues/4422)) ([fe95e15](https://github.com/rudderlabs/rudder-server/commit/fe95e153a319e1ddb3beca2129edbe1607c3348e))
* **deps:** bump github.com/minio/minio-go/v7 from 7.0.66 to 7.0.67 ([#4415](https://github.com/rudderlabs/rudder-server/issues/4415)) ([b569f78](https://github.com/rudderlabs/rudder-server/commit/b569f788db8ce09bee0b152e0015e9a6d2130470))
* **deps:** bump github.com/snowflakedb/gosnowflake from 1.7.2 to 1.8.0 ([a044053](https://github.com/rudderlabs/rudder-server/commit/a0440533ea72771252a48a2afb4b79f26e135b3f))
* **deps:** bump github.com/snowflakedb/gosnowflake from 1.7.2 to 1.8.0 ([#4442](https://github.com/rudderlabs/rudder-server/issues/4442)) ([4070a17](https://github.com/rudderlabs/rudder-server/commit/4070a17153afbbe75e943b1cfeca6b02cd6c068c))
* **deps:** bump golang.org/x/oauth2 from 0.16.0 to 0.17.0 ([#4386](https://github.com/rudderlabs/rudder-server/issues/4386)) ([2f5c7ae](https://github.com/rudderlabs/rudder-server/commit/2f5c7ae76ad273c6b3e572fd036aea2d2662b239))
* **deps:** bump golangci/golangci-lint-action from 3 to 4 ([#4393](https://github.com/rudderlabs/rudder-server/issues/4393)) ([c9928f0](https://github.com/rudderlabs/rudder-server/commit/c9928f0403c4e1bc970767b1b236a329381c2df1))
* fast http client in processor transformer ([#4432](https://github.com/rudderlabs/rudder-server/issues/4432)) ([1bc759b](https://github.com/rudderlabs/rudder-server/commit/1bc759be3d3d6f7e076282264084346e06d39dab))
* fix snyk reported security issues with benchmark k8s deployment ([#4400](https://github.com/rudderlabs/rudder-server/issues/4400)) ([ba93342](https://github.com/rudderlabs/rudder-server/commit/ba933420cb8b53f9950bcbab6391a4c42dbff229))
* merge release 1.20.0 in main branch  ([#4391](https://github.com/rudderlabs/rudder-server/issues/4391)) ([99db4e2](https://github.com/rudderlabs/rudder-server/commit/99db4e29418efca25aa8e7271a0e03a5893ae2ca))
* processor transformer uses parent ctx to create new request ([#4431](https://github.com/rudderlabs/rudder-server/issues/4431)) ([8dde92c](https://github.com/rudderlabs/rudder-server/commit/8dde92cf8161ffeacf4d2538f37fbdacb06249cc))
* send source name in metadata to transformer ([#4443](https://github.com/rudderlabs/rudder-server/issues/4443)) ([3088a10](https://github.com/rudderlabs/rudder-server/commit/3088a10f7ee89a485a9ea895a07cfc3c133f0716))
* set 1000 as default max limit ([#4315](https://github.com/rudderlabs/rudder-server/issues/4315)) ([02fbd08](https://github.com/rudderlabs/rudder-server/commit/02fbd08620323f70c5a1e99277a72653f8f35016))
* some non-exhaustive processor drop count stats ([52a828e](https://github.com/rudderlabs/rudder-server/commit/52a828e3d316e53b115decf495e1f51beaed46c0))
* some non-exhaustive processor drop count stats ([#4446](https://github.com/rudderlabs/rudder-server/issues/4446)) ([61a820d](https://github.com/rudderlabs/rudder-server/commit/61a820dd73dbc7ad2588e887c33eee498c878faf))
* ununsed code ([#4408](https://github.com/rudderlabs/rudder-server/issues/4408)) ([d8c413e](https://github.com/rudderlabs/rudder-server/commit/d8c413e841f79d72d78b707288ae116195d579f2))

## [1.20.0](https://github.com/rudderlabs/rudder-server/compare/v1.19.2...v1.20.0) (2024-02-12)


### Features

* add 'config' field to proxy request for v0 ([#4352](https://github.com/rudderlabs/rudder-server/issues/4352)) ([09b9f71](https://github.com/rudderlabs/rudder-server/commit/09b9f711de70da366e6cdaac3582c1c211efe10f))
* adding sourceId and destinationId in pipeline info metrics ([#4332](https://github.com/rudderlabs/rudder-server/issues/4332)) ([c2d7a42](https://github.com/rudderlabs/rudder-server/commit/c2d7a423854a9ca455e7ff3741862c11c075e153))
* update error table with new columns ([#4356](https://github.com/rudderlabs/rudder-server/issues/4356)) ([9e8ebc6](https://github.com/rudderlabs/rudder-server/commit/9e8ebc6d1b997b643945ffc7e5585fb0dbfbf6cb))


### Bug Fixes

* batchrouter async dest pending event counts aren't being decreased ([#4346](https://github.com/rudderlabs/rudder-server/issues/4346)) ([10c653c](https://github.com/rudderlabs/rudder-server/commit/10c653c4f2ff2171ee17a09d485204d5ade4448e))
* handle consent management configuration fallback for gcm ([#4355](https://github.com/rudderlabs/rudder-server/issues/4355)) ([a418e03](https://github.com/rudderlabs/rudder-server/commit/a418e03282be9bf7a823fcb22320ad6a1ac4118e))
* ignore gwJobs' destinationID in processor rsources.statCollector ([#4321](https://github.com/rudderlabs/rudder-server/issues/4321)) ([ec91612](https://github.com/rudderlabs/rudder-server/commit/ec91612e90d0bc856db4729c2eaa6bf567c78500))
* jobs not draining as fast as we'd like because of rate-limiting etc. ([#4327](https://github.com/rudderlabs/rudder-server/issues/4327)) ([ed301a3](https://github.com/rudderlabs/rudder-server/commit/ed301a3685c937880fdecd258d61c4f688b7ed93))
* marketo bulk upload's upload url preparation fix ([#4358](https://github.com/rudderlabs/rudder-server/issues/4358)) ([c58b486](https://github.com/rudderlabs/rudder-server/commit/c58b48663ce89797de44ba08d105ac246553239f))
* nil load statistics for bigquery ([#4328](https://github.com/rudderlabs/rudder-server/issues/4328)) ([ec91612](https://github.com/rudderlabs/rudder-server/commit/ec91612e90d0bc856db4729c2eaa6bf567c78500))


### Miscellaneous

* add tests for aiokafka consumer ([#4372](https://github.com/rudderlabs/rudder-server/issues/4372)) ([dba6d31](https://github.com/rudderlabs/rudder-server/commit/dba6d31e9dfcc4e4bd61e2d86e8f9769bbb49cea))
* **deps:** bump arduino/setup-protoc from 2 to 3 ([#4363](https://github.com/rudderlabs/rudder-server/issues/4363)) ([14b84bf](https://github.com/rudderlabs/rudder-server/commit/14b84bf5b07c643f21654fc5193b2abc2a5ea463))
* **deps:** bump cloud.google.com/go/bigquery from 1.58.0 to 1.59.0 ([#4374](https://github.com/rudderlabs/rudder-server/issues/4374)) ([0b88164](https://github.com/rudderlabs/rudder-server/commit/0b8816487c8ce1d407b6c27931d1918509b03de0))
* **deps:** bump cloud.google.com/go/pubsub from 1.36.0 to 1.36.1 ([#4369](https://github.com/rudderlabs/rudder-server/issues/4369)) ([6d26af0](https://github.com/rudderlabs/rudder-server/commit/6d26af0e9e95c698f09f5be3f835ea887fe1b65f))
* **deps:** bump codecov/codecov-action from 3 to 4 ([#4362](https://github.com/rudderlabs/rudder-server/issues/4362)) ([1cb7af1](https://github.com/rudderlabs/rudder-server/commit/1cb7af159d2fe398342c429f9d118739b92be56a))
* **deps:** bump github.com/aws/aws-sdk-go from 1.49.21 to 1.50.0 ([#4341](https://github.com/rudderlabs/rudder-server/issues/4341)) ([08aa4ae](https://github.com/rudderlabs/rudder-server/commit/08aa4ae84f1755c98fe248a874c8a74b69a54f7a))
* **deps:** bump github.com/aws/aws-sdk-go from 1.50.10 to 1.50.13 ([#4378](https://github.com/rudderlabs/rudder-server/issues/4378)) ([bb321c8](https://github.com/rudderlabs/rudder-server/commit/bb321c8d32020dd0301fd36cccdc2e45a647fcff))
* **deps:** bump github.com/aws/aws-sdk-go from 1.50.6 to 1.50.10 ([#4365](https://github.com/rudderlabs/rudder-server/issues/4365)) ([95ba15b](https://github.com/rudderlabs/rudder-server/commit/95ba15b8f161018a1d19ed88917d9ce8c0ed6d38))
* **deps:** bump github.com/golang-migrate/migrate/v4 from 4.16.2 to 4.17.0 ([#4302](https://github.com/rudderlabs/rudder-server/issues/4302)) ([a086bfa](https://github.com/rudderlabs/rudder-server/commit/a086bfabedc74408a9c3f96188dc1f84d90f3427))
* **deps:** bump github.com/grpc-ecosystem/grpc-gateway/v2 from 2.18.1 to 2.19.0 ([#4336](https://github.com/rudderlabs/rudder-server/issues/4336)) ([3c63569](https://github.com/rudderlabs/rudder-server/commit/3c635697173adc14c108ee1e5241cf4d0b9650e9))
* **deps:** bump github.com/onsi/ginkgo/v2 from 2.13.2 to 2.15.0 ([#4345](https://github.com/rudderlabs/rudder-server/issues/4345)) ([592fea7](https://github.com/rudderlabs/rudder-server/commit/592fea7ca3c271848c8ac72c90eaf5879b67a6b5))
* **deps:** bump github.com/onsi/gomega from 1.30.0 to 1.31.1 ([#4348](https://github.com/rudderlabs/rudder-server/issues/4348)) ([5d23637](https://github.com/rudderlabs/rudder-server/commit/5d23637a0bfcca1da40db17c1ca4c8429e2d1540))
* **deps:** bump github.com/rudderlabs/bing-ads-go-sdk from 0.2.0 to 0.2.1 ([#4339](https://github.com/rudderlabs/rudder-server/issues/4339)) ([c23c6c3](https://github.com/rudderlabs/rudder-server/commit/c23c6c3c96a3624027dc16eb1417764a99fe9191))
* **deps:** bump github.com/rudderlabs/rudder-go-kit from 0.19.0 to 0.19.1 ([#4338](https://github.com/rudderlabs/rudder-server/issues/4338)) ([abae730](https://github.com/rudderlabs/rudder-server/commit/abae7302874d3e4dc1df96431c626f40d4d034ef))
* **deps:** bump github.com/samber/lo from 1.38.1 to 1.39.0 ([#4320](https://github.com/rudderlabs/rudder-server/issues/4320)) ([a46cf47](https://github.com/rudderlabs/rudder-server/commit/a46cf474429c37b7ccea1ba34e043e4876f4e8ed))
* **deps:** bump github.com/segmentio/kafka-go from 0.4.44 to 0.4.47 ([#4343](https://github.com/rudderlabs/rudder-server/issues/4343)) ([03e6be9](https://github.com/rudderlabs/rudder-server/commit/03e6be9735103afb711ea64e6d3cd96d3b77a27c))
* **deps:** bump github.com/urfave/cli/v2 from 2.25.7 to 2.27.1 ([#4318](https://github.com/rudderlabs/rudder-server/issues/4318)) ([5a0493f](https://github.com/rudderlabs/rudder-server/commit/5a0493f2bbcc9222ed1e4b4d2a8074e2ef384208))
* **deps:** bump go.etcd.io/etcd/api/v3 from 3.5.11 to 3.5.12 ([#4367](https://github.com/rudderlabs/rudder-server/issues/4367)) ([ea66769](https://github.com/rudderlabs/rudder-server/commit/ea667698552d943819ba8545cf514561050e3094))
* **deps:** bump go.etcd.io/etcd/client/v3 from 3.5.11 to 3.5.12 ([#4368](https://github.com/rudderlabs/rudder-server/issues/4368)) ([3acd5e6](https://github.com/rudderlabs/rudder-server/commit/3acd5e6748799817ecdd2ec1529f31b4a0021aa3))
* **deps:** bump golang.org/x/oauth2 from 0.15.0 to 0.16.0 ([#4319](https://github.com/rudderlabs/rudder-server/issues/4319)) ([cbf1b0f](https://github.com/rudderlabs/rudder-server/commit/cbf1b0f722e2e398616a9188b95ae029c12e20a5))
* **deps:** bump google.golang.org/api from 0.156.0 to 0.157.0 ([#4342](https://github.com/rudderlabs/rudder-server/issues/4342)) ([3e448f9](https://github.com/rudderlabs/rudder-server/commit/3e448f92c2fe17ebdf65da0907ea65baec6de61e))
* **deps:** bump google.golang.org/api from 0.160.0 to 0.161.0 ([#4366](https://github.com/rudderlabs/rudder-server/issues/4366)) ([b917316](https://github.com/rudderlabs/rudder-server/commit/b917316e5d3bdb972151ea5fa26eb9f75a6f5074))
* **deps:** bump peter-evans/repository-dispatch from 2 to 3 ([#4354](https://github.com/rudderlabs/rudder-server/issues/4354)) ([166de8a](https://github.com/rudderlabs/rudder-server/commit/166de8a82c3966dd51d0edb0b1018cc8f54ad86f))
* fix code cov breaking change ([#4379](https://github.com/rudderlabs/rudder-server/issues/4379)) ([888a354](https://github.com/rudderlabs/rudder-server/commit/888a354b0a2539c7ac01d0b9a0c76d820bd46776))
* integration test for rETL flow ([#4324](https://github.com/rudderlabs/rudder-server/issues/4324)) ([8c92520](https://github.com/rudderlabs/rudder-server/commit/8c925208556d9e4c470170d06095d6ea5ad750f4))
* reduce cardinality of warehouse metrics ([#4364](https://github.com/rudderlabs/rudder-server/issues/4364)) ([2cd917c](https://github.com/rudderlabs/rudder-server/commit/2cd917c6be1981a9424bd292d75154147bdfa604))
* revert update error table with new columns ([#4380](https://github.com/rudderlabs/rudder-server/issues/4380)) ([8119fe3](https://github.com/rudderlabs/rudder-server/commit/8119fe3209bdbb2b90d2d36dadb65fba696060c0))
* set container and account name for load file does not exist test for databricks ([#4361](https://github.com/rudderlabs/rudder-server/issues/4361)) ([59ecda8](https://github.com/rudderlabs/rudder-server/commit/59ecda80c01cf31101871dce439cb21e4275644c))
* using new kit kafka client and docker resources ([#4350](https://github.com/rudderlabs/rudder-server/issues/4350)) ([4fa88cb](https://github.com/rudderlabs/rudder-server/commit/4fa88cb86216f187b2f73a2e3d39fd25bb6b6687))

## [1.19.2](https://github.com/rudderlabs/rudder-server/compare/v1.19.1...v1.19.2) (2024-01-18)


### Bug Fixes

* nil load statistics for bigquery ([#4328](https://github.com/rudderlabs/rudder-server/issues/4328)) ([48cd75c](https://github.com/rudderlabs/rudder-server/commit/48cd75cc9ada8a7ad401089e9204ce1e6d81a5f6))

## [1.19.1](https://github.com/rudderlabs/rudder-server/compare/v1.19.0...v1.19.1) (2024-01-16)


### Bug Fixes

* ignore gwJobs' destinationID in processor rsources.statCollector ([#4321](https://github.com/rudderlabs/rudder-server/issues/4321)) ([8d58bd5](https://github.com/rudderlabs/rudder-server/commit/8d58bd5bbe8399070f826cdb442fbbfcc867e41e))

## [1.19.0](https://github.com/rudderlabs/rudder-server/compare/v1.18.0...v1.19.0) (2024-01-15)


### Features

* add 'config' field to proxy request ([#4264](https://github.com/rudderlabs/rudder-server/issues/4264)) ([1c3fb01](https://github.com/rudderlabs/rudder-server/commit/1c3fb01f65bd74a1def1d2e8c1bd1f45340834c7))
* add destinationID to rETL endpoint ([#4234](https://github.com/rudderlabs/rudder-server/issues/4234)) ([2c02dc2](https://github.com/rudderlabs/rudder-server/commit/2c02dc25a81cfe4aa60302d27db1bc44169ccbdc))
* add support for regulation from features.json ([#4304](https://github.com/rudderlabs/rudder-server/issues/4304)) ([3c2fcf6](https://github.com/rudderlabs/rudder-server/commit/3c2fcf634a10862639871f7888331e58cf1ba7a5))
* add version deprecation error-code identification logic ([#3995](https://github.com/rudderlabs/rudder-server/issues/3995)) ([866393d](https://github.com/rudderlabs/rudder-server/commit/866393d6dfd2bf9f60819bc8bfebd0c2fb2b2f54))
* added sprig in supportedDestionations for user deletion ([#4285](https://github.com/rudderlabs/rudder-server/issues/4285)) ([e3b8018](https://github.com/rudderlabs/rudder-server/commit/e3b8018170092da20011a7460d34ab8016b42787))
* filter destinations for events from rETL in processor ([#4247](https://github.com/rudderlabs/rudder-server/issues/4247)) ([2b82920](https://github.com/rudderlabs/rudder-server/commit/2b8292009d0db41504e87bf99d2ba76b3125e435))
* lower retry limits(fail-fast) for sources jobs in batchrouter ([#4310](https://github.com/rudderlabs/rudder-server/issues/4310)) ([d7cbc8c](https://github.com/rudderlabs/rudder-server/commit/d7cbc8ce8b7d3a85ca95b249a713785706bdf1f2))
* support for adaptive rate limiting [PIPE-481] ([#4160](https://github.com/rudderlabs/rudder-server/issues/4160)) ([40586e5](https://github.com/rudderlabs/rudder-server/commit/40586e51a4948ea72c698608bcaf393a9afdaa82))
* tracing support for gateway, processor and router ([#4248](https://github.com/rudderlabs/rudder-server/issues/4248)) ([7dc7747](https://github.com/rudderlabs/rudder-server/commit/7dc7747e252214c0e0f2a39381ee96c75b4024c7))
* warehouse append vs merge ([#4139](https://github.com/rudderlabs/rudder-server/issues/4139)) ([40586e5](https://github.com/rudderlabs/rudder-server/commit/40586e51a4948ea72c698608bcaf393a9afdaa82))


### Bug Fixes

* adapt connection timeout for sql for redshift ([#4253](https://github.com/rudderlabs/rudder-server/issues/4253)) ([1ff6f90](https://github.com/rudderlabs/rudder-server/commit/1ff6f90c895476ae2659273eaea1dca0fdb57a1c))
* adaptiveWindow default value should be more than 0 ([#4312](https://github.com/rudderlabs/rudder-server/issues/4312)) ([5108d45](https://github.com/rudderlabs/rudder-server/commit/5108d45dfb95d7f0110909bb1737689534b31b51))
* add wait for get supported destinations in regulation worker ([#4311](https://github.com/rudderlabs/rudder-server/issues/4311)) ([cfed04a](https://github.com/rudderlabs/rudder-server/commit/cfed04aea72d831434da318cb9f915ace73e69eb))
* bigquery job statistics for rate limit ([#4272](https://github.com/rudderlabs/rudder-server/issues/4272)) ([9842f64](https://github.com/rudderlabs/rudder-server/commit/9842f64571f8f5cc08cce90192383e5ddc375fcf))
* changing eventNames longer than configured max length to ":max-length-exceeded:" before sending to reporting ([#4244](https://github.com/rudderlabs/rudder-server/issues/4244)) ([719396f](https://github.com/rudderlabs/rudder-server/commit/719396fcb20e561a58d69465399f33a380fb305e))
* **ci:** fix distpatch event action typo ([#4252](https://github.com/rudderlabs/rudder-server/issues/4252)) ([1057ee1](https://github.com/rudderlabs/rudder-server/commit/1057ee165f31e7a09a410b2d447f4c67e9ee552c))
* exhaust error index jobs when work is called ([#4295](https://github.com/rudderlabs/rudder-server/issues/4295)) ([b7b75ad](https://github.com/rudderlabs/rudder-server/commit/b7b75ad1b45e6e5864dbc58f8e2608da1e28ab02))
* gateway stat tags when source is disabled ([#4215](https://github.com/rudderlabs/rudder-server/issues/4215)) ([85235bb](https://github.com/rudderlabs/rudder-server/commit/85235bba0d72832f00243431c1304b6cb00485f7))
* ignore destinationID in gateway rsources.statCollector ([#4299](https://github.com/rudderlabs/rudder-server/issues/4299)) ([eece12b](https://github.com/rudderlabs/rudder-server/commit/eece12b7df16a0068bcb595f09388a531254d14e))
* **processor:** duplicate rsources out stats can be recorded in case of a retry due to an operation timeout ([#4223](https://github.com/rudderlabs/rudder-server/issues/4223)) ([a7c373a](https://github.com/rudderlabs/rudder-server/commit/a7c373ab89068d933bff390e4e6eb97203960e7d))
* pubsub channel not closing during close if no value has been published ([#4269](https://github.com/rudderlabs/rudder-server/issues/4269)) ([ab0e0d9](https://github.com/rudderlabs/rudder-server/commit/ab0e0d9f6010c19126e676945961765b4f7c582f))
* return only the latest namespace entry when fetching tables from warehouse ([#4287](https://github.com/rudderlabs/rudder-server/issues/4287)) ([8f1e6b1](https://github.com/rudderlabs/rudder-server/commit/8f1e6b10d37b3b0e6c25a84b6948d85757a71c1d))
* server panics during shutdown with reporting metrics: failed to store jobs: context canceled ([#4228](https://github.com/rudderlabs/rudder-server/issues/4228)) ([68e52d5](https://github.com/rudderlabs/rudder-server/commit/68e52d553dba42e465958c106554b68f79a5919a))


### Miscellaneous

* adapt rudder-go-kit v0.19.0 changes ([#4227](https://github.com/rudderlabs/rudder-server/issues/4227)) ([08c0864](https://github.com/rudderlabs/rudder-server/commit/08c0864f5cb1721aaeca57c63ed490a7c9779128))
* add env to enable throttlerV2 ([#4313](https://github.com/rudderlabs/rudder-server/issues/4313)) ([139d46e](https://github.com/rudderlabs/rudder-server/commit/139d46e3b9e7bdb14c7d37361f3f216b0722f718))
* additional error mappings for deltalake ([#4265](https://github.com/rudderlabs/rudder-server/issues/4265)) ([35cc8e9](https://github.com/rudderlabs/rudder-server/commit/35cc8e9aef8d2eb1129149f01472a37c9914df29))
* autofix corrupted job-status stats ([#4224](https://github.com/rudderlabs/rudder-server/issues/4224)) ([781f24f](https://github.com/rudderlabs/rudder-server/commit/781f24f546302b0e76d07ba91ffae92739495526))
* backend config calls metric ([#4306](https://github.com/rudderlabs/rudder-server/issues/4306)) ([b03aaba](https://github.com/rudderlabs/rudder-server/commit/b03aaba7d642386579dc989109f82af959a3d0b3))
* backend config response size metric ([#4309](https://github.com/rudderlabs/rudder-server/issues/4309)) ([2fbf4c5](https://github.com/rudderlabs/rudder-server/commit/2fbf4c55370ff5875403a64f5c2cd55c719a8c8e))
* change the max limit to take multiplier of the existing limits ([#4263](https://github.com/rudderlabs/rudder-server/issues/4263)) ([7c4cc03](https://github.com/rudderlabs/rudder-server/commit/7c4cc03eb884bb5b8c00dbd97f9015dbe10d4b69))
* **ci:** automated deployment ([875cc54](https://github.com/rudderlabs/rudder-server/commit/875cc54c14db28202be68db55ef8f06e07537645))
* custom buckets for gw request size ([#4275](https://github.com/rudderlabs/rudder-server/issues/4275)) ([6466a9b](https://github.com/rudderlabs/rudder-server/commit/6466a9bd25abb124f2f344e8477e1565bc1c37e1))
* **deps:** bump actions/download-artifact from 3 to 4 ([#4240](https://github.com/rudderlabs/rudder-server/issues/4240)) ([d8d980d](https://github.com/rudderlabs/rudder-server/commit/d8d980d277015633c7b447163421ef2bc3654d5f))
* **deps:** bump actions/labeler from 4 to 5 ([#4192](https://github.com/rudderlabs/rudder-server/issues/4192)) ([21c5fab](https://github.com/rudderlabs/rudder-server/commit/21c5fabdc484989b8105ba866fb5a2823e9232e5))
* **deps:** bump actions/setup-go from 4 to 5 ([#4212](https://github.com/rudderlabs/rudder-server/issues/4212)) ([c306dff](https://github.com/rudderlabs/rudder-server/commit/c306dfff61d2f6aff68e2fcdf88c0a903f72f6b6))
* **deps:** bump actions/stale from 8 to 9 ([#4216](https://github.com/rudderlabs/rudder-server/issues/4216)) ([6f88c3f](https://github.com/rudderlabs/rudder-server/commit/6f88c3f5749f3d0e240f4dce37d1a1460f6883d1))
* **deps:** bump actions/upload-artifact from 3 to 4 ([#4239](https://github.com/rudderlabs/rudder-server/issues/4239)) ([426d3bf](https://github.com/rudderlabs/rudder-server/commit/426d3bf9e0dbb68eb6f5d5950be2248b3c5d5575))
* **deps:** bump cloud.google.com/go/storage from 1.34.1 to 1.36.0 ([#4236](https://github.com/rudderlabs/rudder-server/issues/4236)) ([db00c39](https://github.com/rudderlabs/rudder-server/commit/db00c39692da4c981b90683270f159ffde865e27))
* **deps:** bump github.com/aws/aws-sdk-go from 1.48.11 to 1.49.15 ([#4283](https://github.com/rudderlabs/rudder-server/issues/4283)) ([78a64d3](https://github.com/rudderlabs/rudder-server/commit/78a64d3b35914b90737a70a22d36bed6f81f5ecc))
* **deps:** bump github.com/aws/aws-sdk-go from 1.49.15 to 1.49.17 ([#4294](https://github.com/rudderlabs/rudder-server/issues/4294)) ([3088bba](https://github.com/rudderlabs/rudder-server/commit/3088bba8329bf320518ee8a6520afa2f43165b94))
* **deps:** bump github.com/dvsekhvalnov/jose2go from 1.5.0 to 1.6.0 ([#4260](https://github.com/rudderlabs/rudder-server/issues/4260)) ([bfa407f](https://github.com/rudderlabs/rudder-server/commit/bfa407fa915a543b27a076cf50f20bab17f0e9c3))
* **deps:** bump github.com/marcboeker/go-duckdb from 1.5.1 to 1.5.6 ([#4277](https://github.com/rudderlabs/rudder-server/issues/4277)) ([854242c](https://github.com/rudderlabs/rudder-server/commit/854242cf16f7b8067afe03ccab439f55a005cbab))
* **deps:** bump github.com/mkmik/multierror from 0.3.0 to 0.4.0 ([#4276](https://github.com/rudderlabs/rudder-server/issues/4276)) ([47a2d14](https://github.com/rudderlabs/rudder-server/commit/47a2d14689352658a654e9be69b1fbf5411479dd))
* **deps:** bump github.com/redis/go-redis/v9 from 9.3.0 to 9.4.0 ([#4292](https://github.com/rudderlabs/rudder-server/issues/4292)) ([5bdc43c](https://github.com/rudderlabs/rudder-server/commit/5bdc43cc14d98fada485cdafd2b615f0e6310003))
* **deps:** bump github.com/snowflakedb/gosnowflake from 1.6.25 to 1.7.0 ([#4190](https://github.com/rudderlabs/rudder-server/issues/4190)) ([40586e5](https://github.com/rudderlabs/rudder-server/commit/40586e51a4948ea72c698608bcaf393a9afdaa82))
* **deps:** bump github.com/snowflakedb/gosnowflake from 1.6.25 to 1.7.0 ([#4190](https://github.com/rudderlabs/rudder-server/issues/4190)) ([2072e2e](https://github.com/rudderlabs/rudder-server/commit/2072e2e4064a87b1c32c41084f0322aea350fd2e))
* **deps:** bump github.com/snowflakedb/gosnowflake from 1.7.0 to 1.7.1 ([#4300](https://github.com/rudderlabs/rudder-server/issues/4300)) ([cad4c62](https://github.com/rudderlabs/rudder-server/commit/cad4c62bbcf8ffb205b4491d6da234bce7b5bfac))
* **deps:** bump github.com/spf13/cast from 1.5.1 to 1.6.0 ([#4191](https://github.com/rudderlabs/rudder-server/issues/4191)) ([8aa4294](https://github.com/rudderlabs/rudder-server/commit/8aa4294deb6207cc50ab3177730df26fdccb4012))
* **deps:** bump go.etcd.io/etcd/client/v3 from 3.5.10 to 3.5.11 ([#4254](https://github.com/rudderlabs/rudder-server/issues/4254)) ([c1758a6](https://github.com/rudderlabs/rudder-server/commit/c1758a6d7ae198586749f30b89370316aa889309))
* **deps:** bump golang.org/x/sync from 0.5.0 to 0.6.0 ([#4291](https://github.com/rudderlabs/rudder-server/issues/4291)) ([266fb11](https://github.com/rudderlabs/rudder-server/commit/266fb11839ebcb30aac400385f7debfb82fd16dc))
* **deps:** bump google.golang.org/api from 0.153.0 to 0.155.0 ([#4282](https://github.com/rudderlabs/rudder-server/issues/4282)) ([3ecc0a6](https://github.com/rudderlabs/rudder-server/commit/3ecc0a61e599a2200a60a4c05150668668eadc15))
* enabling gateway to ingest events even when sharedDB is down ([#4262](https://github.com/rudderlabs/rudder-server/issues/4262)) ([bd365b5](https://github.com/rudderlabs/rudder-server/commit/bd365b50d7b537c5144cee495af6f491ed2736c1))
* error index file path collision ([#4297](https://github.com/rudderlabs/rudder-server/issues/4297)) ([37b2e35](https://github.com/rudderlabs/rudder-server/commit/37b2e35575e362c894c03e176dbb650f61d9c6af))
* fix flaky test for tables for connections from wh schemas as ordering for tables can be different ([#4307](https://github.com/rudderlabs/rudder-server/issues/4307)) ([ac2e155](https://github.com/rudderlabs/rudder-server/commit/ac2e155d6c7d6a8a448bef43730aab03afc17dac))
* flaky docker test ([#4286](https://github.com/rudderlabs/rudder-server/issues/4286)) ([b928bfe](https://github.com/rudderlabs/rudder-server/commit/b928bfe1ef8e9dd73214c7e3bf162d78a57055c3))
* flaky oauth test ([#4280](https://github.com/rudderlabs/rudder-server/issues/4280)) ([d078c93](https://github.com/rudderlabs/rudder-server/commit/d078c9350f496186e11d4dfe7f8ab32a4563ee21))
* improve error logging ([#4288](https://github.com/rudderlabs/rudder-server/issues/4288)) ([9cb9caf](https://github.com/rudderlabs/rudder-server/commit/9cb9caff24ba945825610ca280609c754ed400f2))
* improve error logs during jobsdb backup table test ([#4308](https://github.com/rudderlabs/rudder-server/issues/4308)) ([aea58d7](https://github.com/rudderlabs/rudder-server/commit/aea58d7d4805fe6d61953da14f0f3900a8f60d88))
* improve error logs during jobsdb backup table test: ([aea58d7](https://github.com/rudderlabs/rudder-server/commit/aea58d7d4805fe6d61953da14f0f3900a8f60d88))
* include the component in application_name of postgres connection ([#4225](https://github.com/rudderlabs/rudder-server/issues/4225)) ([dcf73f0](https://github.com/rudderlabs/rudder-server/commit/dcf73f07d290b3fa52578b0c51f05ed2809e4fd5))
* remove events schemas v1 ([#3923](https://github.com/rudderlabs/rudder-server/issues/3923)) ([40586e5](https://github.com/rudderlabs/rudder-server/commit/40586e51a4948ea72c698608bcaf393a9afdaa82))
* remove events schemas v1 ([#3923](https://github.com/rudderlabs/rudder-server/issues/3923)) ([14466dc](https://github.com/rudderlabs/rudder-server/commit/14466dc8d8f2344ca5c690d40a0e790e1dbeeb9b))
* remove namespace tag from error_detail_reporting_failures metric ([#4305](https://github.com/rudderlabs/rudder-server/issues/4305)) ([6c2d900](https://github.com/rudderlabs/rudder-server/commit/6c2d90060ad2f060b3fcc98755b6868d57c2f9bd))
* source category set to event stream as default ([#4226](https://github.com/rudderlabs/rudder-server/issues/4226)) ([af82a6f](https://github.com/rudderlabs/rudder-server/commit/af82a6f60521847ae98cbad7dd938ee44c7a9b13))
* support concurrent addition of failed keys for the same target ([#4241](https://github.com/rudderlabs/rudder-server/issues/4241)) ([95ff5ae](https://github.com/rudderlabs/rudder-server/commit/95ff5ae4286dba8b82da90a5f220d43fa64f871b))
* tune shared db connection pooling ([#4213](https://github.com/rudderlabs/rudder-server/issues/4213)) ([cfe458a](https://github.com/rudderlabs/rudder-server/commit/cfe458a498417ced20393ee7fef3088b68331d0f))
* upgrade 'pinned' go package versions ([#4270](https://github.com/rudderlabs/rudder-server/issues/4270)) ([befbc96](https://github.com/rudderlabs/rudder-server/commit/befbc96c1a7a1b195a1ad6c737ae45b9fd50af54))
* upgrade sql tunnels to v0.1.6 ([#4296](https://github.com/rudderlabs/rudder-server/issues/4296)) ([47dc055](https://github.com/rudderlabs/rudder-server/commit/47dc055ed8f57ef2777558fe516cd6c4df47b635))
* use local db in rsources handler for verifying job completed status ([#4245](https://github.com/rudderlabs/rudder-server/issues/4245)) ([d53aa80](https://github.com/rudderlabs/rudder-server/commit/d53aa8074359927547e601cbe68039f51f7c375c))

## [1.18.2](https://github.com/rudderlabs/rudder-server/compare/v1.18.1...v1.18.2) (2023-12-12)


### Bug Fixes

* server panics during shutdown with reporting metrics: failed to store jobs: context canceled ([#4228](https://github.com/rudderlabs/rudder-server/issues/4228)) ([c5cb5a8](https://github.com/rudderlabs/rudder-server/commit/c5cb5a84ba13a1a42f76794e64e3fe1f29a2658e))

## [1.18.1](https://github.com/rudderlabs/rudder-server/compare/v1.18.0...v1.18.1) (2023-12-07)


### Miscellaneous

* tune shared db connection pooling ([#4213](https://github.com/rudderlabs/rudder-server/issues/4213)) ([01c90fc](https://github.com/rudderlabs/rudder-server/commit/01c90fc5b1fc64f9ab2471fea9518bca00b47284))

## [1.18.0](https://github.com/rudderlabs/rudder-server/compare/v1.17.0...v1.18.0) (2023-12-05)


### Features

* a table for all drain configuration(jobRunID for now) ([#4153](https://github.com/rudderlabs/rudder-server/issues/4153)) ([3d605d3](https://github.com/rudderlabs/rudder-server/commit/3d605d389aec0b49e13d7e550049f00f4df61da9))
* append only tables config for snowflake ([#4186](https://github.com/rudderlabs/rudder-server/issues/4186)) ([09a1ab0](https://github.com/rudderlabs/rudder-server/commit/09a1ab053f504b377fa4379c17471b6d70d5e2ee))
* capture delayed events ([#4104](https://github.com/rudderlabs/rudder-server/issues/4104)) ([f9f8782](https://github.com/rudderlabs/rudder-server/commit/f9f8782f6019e012246d6aeffb3f10a2e888aa6e))
* generic consent management ([#4056](https://github.com/rudderlabs/rudder-server/issues/4056)) ([0f202e8](https://github.com/rudderlabs/rudder-server/commit/0f202e8c4c29fe54aa4a9802a9d578ab6a7f864e))
* include error codes in v2 failed-records response payload ([#4116](https://github.com/rudderlabs/rudder-server/issues/4116)) ([e803bf9](https://github.com/rudderlabs/rudder-server/commit/e803bf92c59f9ef38953f2436205f9ff47f594a3))
* introduce random sleep before clickhouse loads ([#4193](https://github.com/rudderlabs/rudder-server/issues/4193)) ([85cfdcf](https://github.com/rudderlabs/rudder-server/commit/85cfdcf13ba4e6bab02ec698c94679f2cbcc64e2))
* partial failure support for delivery via transformer proxy ([#4131](https://github.com/rudderlabs/rudder-server/issues/4131)) ([a7e2e81](https://github.com/rudderlabs/rudder-server/commit/a7e2e81a10ab6d44826601fc39dc58fc91e4ab5d))


### Bug Fixes

* add autovacuum_vacuum_cost_limit to the reports table [PIPE-512] ([#4136](https://github.com/rudderlabs/rudder-server/issues/4136)) ([690aeb0](https://github.com/rudderlabs/rudder-server/commit/690aeb010a1b98c0f52c347b77d9d79ae6df9a47))
* align gha pr comment with workflow config ([#4194](https://github.com/rudderlabs/rudder-server/issues/4194)) ([1355c96](https://github.com/rudderlabs/rudder-server/commit/1355c96de2665adf5c6d4b822bb604809973e469))
* clickhouse zookeeper table metadata ([#4121](https://github.com/rudderlabs/rudder-server/issues/4121)) ([41e060a](https://github.com/rudderlabs/rudder-server/commit/41e060a3d71d44ba1c23db3843231c313298f893))
* error reporting handling and config changes ([#4195](https://github.com/rudderlabs/rudder-server/issues/4195)) ([70af46e](https://github.com/rudderlabs/rudder-server/commit/70af46e708d28a715d3ad31e22ee3f9d28ece30f))
* gateway responds with http status 500 and body pq: invalid byte sequence for encoding UTF8: 0x00 ([#4161](https://github.com/rudderlabs/rudder-server/issues/4161)) ([7b118b9](https://github.com/rudderlabs/rudder-server/commit/7b118b9be0137863b65ac60514828f8462b2313e))
* graceful termination for cron tracker ([#4128](https://github.com/rudderlabs/rudder-server/issues/4128)) ([cb33412](https://github.com/rudderlabs/rudder-server/commit/cb334126a4b7646ae8990db87c97fa52d9f65cce))
* snowflake delete ([#4179](https://github.com/rudderlabs/rudder-server/issues/4179)) ([906e5b0](https://github.com/rudderlabs/rudder-server/commit/906e5b061d79070f6445bc153abd2f3f40a16e28))
* source no pending jobs ([#4197](https://github.com/rudderlabs/rudder-server/issues/4197)) ([79f8551](https://github.com/rudderlabs/rudder-server/commit/79f8551bd0707803a5a8f9956f6904887f1b2bbd))
* warehouse archiver integration tests ([#4135](https://github.com/rudderlabs/rudder-server/issues/4135)) ([cb33412](https://github.com/rudderlabs/rudder-server/commit/cb334126a4b7646ae8990db87c97fa52d9f65cce))
* **warehouse:** crash recovery without panics ([#4182](https://github.com/rudderlabs/rudder-server/issues/4182)) ([a97436e](https://github.com/rudderlabs/rudder-server/commit/a97436e51b04ba8bda65170c45379324fafe2f73))


### Miscellaneous

* add a dial timeout of 10 seconds in etcd client during tests ([#4127](https://github.com/rudderlabs/rudder-server/issues/4127)) ([cb33412](https://github.com/rudderlabs/rudder-server/commit/cb334126a4b7646ae8990db87c97fa52d9f65cce))
* **deps:** bump actions/checkout from 3 to 4 ([#4151](https://github.com/rudderlabs/rudder-server/issues/4151)) ([1621628](https://github.com/rudderlabs/rudder-server/commit/162162878e9f810fb91fcc07571b29a64065236e))
* **deps:** bump actions/stale from 5 to 8 ([#4149](https://github.com/rudderlabs/rudder-server/issues/4149)) ([0534c38](https://github.com/rudderlabs/rudder-server/commit/0534c381425c9390d53d7417b865504927163684))
* **deps:** bump amannn/action-semantic-pull-request from 4 to 5 ([#4168](https://github.com/rudderlabs/rudder-server/issues/4168)) ([324e9d9](https://github.com/rudderlabs/rudder-server/commit/324e9d969a0121b1c6157371d91bd5083d80e74c))
* **deps:** bump arduino/setup-protoc from 1 to 2 ([#4150](https://github.com/rudderlabs/rudder-server/issues/4150)) ([f97b69c](https://github.com/rudderlabs/rudder-server/commit/f97b69c1955d6ba5a8d173d220fef508aaa53f29))
* **deps:** bump beatlabs/delete-old-branches-action from 0.0.9 to 0.0.10 ([#4147](https://github.com/rudderlabs/rudder-server/issues/4147)) ([95f5ec2](https://github.com/rudderlabs/rudder-server/commit/95f5ec23ce03904565c8c996e3c6d8d43e2f6a37))
* **deps:** bump docker/build-push-action from 3 to 5 ([#4148](https://github.com/rudderlabs/rudder-server/issues/4148)) ([cebce15](https://github.com/rudderlabs/rudder-server/commit/cebce1571f2b1f6958365a262afb8cecfc6a810d))
* **deps:** bump docker/login-action from 2 to 3 ([#4155](https://github.com/rudderlabs/rudder-server/issues/4155)) ([38986ed](https://github.com/rudderlabs/rudder-server/commit/38986ed8d584db4f02ec70bb462a1b844597d44a))
* **deps:** bump docker/metadata-action from 4 to 5 ([#4167](https://github.com/rudderlabs/rudder-server/issues/4167)) ([a61ab5f](https://github.com/rudderlabs/rudder-server/commit/a61ab5f2abd7b629e5e3e946f85cb41441552ca1))
* **deps:** bump github.com/aws/aws-sdk-go from 1.46.4 to 1.47.10 ([#4134](https://github.com/rudderlabs/rudder-server/issues/4134)) ([cb33412](https://github.com/rudderlabs/rudder-server/commit/cb334126a4b7646ae8990db87c97fa52d9f65cce))
* **deps:** bump github.com/aws/aws-sdk-go from 1.47.10 to 1.47.11 ([#4143](https://github.com/rudderlabs/rudder-server/issues/4143)) ([3e103d3](https://github.com/rudderlabs/rudder-server/commit/3e103d34603ec518ad7928886d6299608fc83e64))
* **deps:** bump github.com/grpc-ecosystem/grpc-gateway/v2 from 2.16.0 to 2.18.1 ([#4091](https://github.com/rudderlabs/rudder-server/issues/4091)) ([cb33412](https://github.com/rudderlabs/rudder-server/commit/cb334126a4b7646ae8990db87c97fa52d9f65cce))
* **deps:** bump github.com/hashicorp/go-retryablehttp from 0.7.4 to 0.7.5 ([#4107](https://github.com/rudderlabs/rudder-server/issues/4107)) ([2400b7a](https://github.com/rudderlabs/rudder-server/commit/2400b7a1d024ede12475d5f566ac365fc854acc8))
* **deps:** bump github.com/minio/minio-go/v7 from 7.0.63 to 7.0.64 ([#4177](https://github.com/rudderlabs/rudder-server/issues/4177)) ([6da3150](https://github.com/rudderlabs/rudder-server/commit/6da31507722e7c0aa8b1457f06230016144ebb68))
* **deps:** bump github.com/onsi/ginkgo/v2 from 2.13.0 to 2.13.2 ([#4180](https://github.com/rudderlabs/rudder-server/issues/4180)) ([58d1a97](https://github.com/rudderlabs/rudder-server/commit/58d1a97a9ed5b4653351419f1f5f92bbdfe4cd20))
* **deps:** bump github.com/onsi/gomega from 1.29.0 to 1.30.0 ([#4114](https://github.com/rudderlabs/rudder-server/issues/4114)) ([cb33412](https://github.com/rudderlabs/rudder-server/commit/cb334126a4b7646ae8990db87c97fa52d9f65cce))
* **deps:** bump golang.org/x/oauth2 from 0.14.0 to 0.15.0 ([#4185](https://github.com/rudderlabs/rudder-server/issues/4185)) ([6dbccb3](https://github.com/rudderlabs/rudder-server/commit/6dbccb37bd7930930e5a53552e5dc84c4a4abaf3))
* **deps:** bump google-github-actions/release-please-action from 3 to 4 ([#4184](https://github.com/rudderlabs/rudder-server/issues/4184)) ([5845a02](https://github.com/rudderlabs/rudder-server/commit/5845a02a30bccd537b0f3b94426d9ce19df57079))
* **deps:** revert google-github-actions/release-please-action from 4 to 3 ([#4203](https://github.com/rudderlabs/rudder-server/issues/4203)) ([26ef4b1](https://github.com/rudderlabs/rudder-server/commit/26ef4b1a963e44f750bdf9f2b47614a9d9534a2a))
* enforce slices instead of exp/slices pkg ([#4047](https://github.com/rudderlabs/rudder-server/issues/4047)) ([cb33412](https://github.com/rudderlabs/rudder-server/commit/cb334126a4b7646ae8990db87c97fa52d9f65cce))
* error logs for unmarshal error debugging ([#4181](https://github.com/rudderlabs/rudder-server/issues/4181)) ([852e1b9](https://github.com/rudderlabs/rudder-server/commit/852e1b9b6800130eb6f1b4433427882d8409d94e))
* filtered and error stats separated in processor ([#4137](https://github.com/rudderlabs/rudder-server/issues/4137)) ([22e4944](https://github.com/rudderlabs/rudder-server/commit/22e4944a554e83fa94c833c58f5e87edd55d63fb))
* improve fatal log during panic capture ([#4189](https://github.com/rudderlabs/rudder-server/issues/4189)) ([7ff4103](https://github.com/rudderlabs/rudder-server/commit/7ff4103b1e6b47cf71ffdd4d2e855efadfa09ced))
* improve rsources service table setup procedure ([#4165](https://github.com/rudderlabs/rudder-server/issues/4165)) ([42d5130](https://github.com/rudderlabs/rudder-server/commit/42d513043cf86dba14a08bfb0d4713a84254159f))
* include all aborted jobs in failed records ([362f65a](https://github.com/rudderlabs/rudder-server/commit/362f65a5e0b336b0f608a395ab15fba0a6961695))
* include all aborted jobs in failed records ([#4154](https://github.com/rudderlabs/rudder-server/issues/4154)) ([ba5b80f](https://github.com/rudderlabs/rudder-server/commit/ba5b80ffbbf8c2f23e72a03af8dba9cba5ec0b02))
* include github-actions and docker updates (PIPE-539) ([#4144](https://github.com/rudderlabs/rudder-server/issues/4144)) ([61f3957](https://github.com/rudderlabs/rudder-server/commit/61f395711b9175de9d9d625b5a19cbf9917babae))
* increasing health timeout ([6c28e25](https://github.com/rudderlabs/rudder-server/commit/6c28e2599d77d72c1d2c126a8b6b795f8563f4ac))
* introduce loadfiles GetByID ([#4093](https://github.com/rudderlabs/rudder-server/issues/4093)) ([cb33412](https://github.com/rudderlabs/rudder-server/commit/cb334126a4b7646ae8990db87c97fa52d9f65cce))
* kafka batch integration test ([#4146](https://github.com/rudderlabs/rudder-server/issues/4146)) ([6c28e25](https://github.com/rudderlabs/rudder-server/commit/6c28e2599d77d72c1d2c126a8b6b795f8563f4ac))
* linter fixes for enterprise and event-schema in rudder-server ([#4021](https://github.com/rudderlabs/rudder-server/issues/4021)) ([cb33412](https://github.com/rudderlabs/rudder-server/commit/cb334126a4b7646ae8990db87c97fa52d9f65cce))
* populate total events ([#4099](https://github.com/rudderlabs/rudder-server/issues/4099)) ([cb33412](https://github.com/rudderlabs/rudder-server/commit/cb334126a4b7646ae8990db87c97fa52d9f65cce))
* **processor:** include partition tag in stats ([#4170](https://github.com/rudderlabs/rudder-server/issues/4170)) ([1eecaa9](https://github.com/rudderlabs/rudder-server/commit/1eecaa95ffe8af636f6de17a84ac1446e2e9fe06))
* revert data bricks sql client to 1.4.0 ([#4157](https://github.com/rudderlabs/rudder-server/issues/4157)) ([ea455ca](https://github.com/rudderlabs/rudder-server/commit/ea455cae88a637bfa4808ba0ab0c91c87c594946))
* **router:** fine grained job iterator configuration ([#4169](https://github.com/rudderlabs/rudder-server/issues/4169)) ([b1bbf7a](https://github.com/rudderlabs/rudder-server/commit/b1bbf7a9748586a6dcc58b1e372d06c34f99180e))
* **router:** interruption of iterator should cause router to sleep ([#4171](https://github.com/rudderlabs/rudder-server/issues/4171)) ([d29f819](https://github.com/rudderlabs/rudder-server/commit/d29f819f7212063266170093fda5bd318feea407))
* **router:** interuption of iterator should cause router to sleep ([d29f819](https://github.com/rudderlabs/rudder-server/commit/d29f819f7212063266170093fda5bd318feea407))
* split integration tests ([#4138](https://github.com/rudderlabs/rudder-server/issues/4138)) ([cb33412](https://github.com/rudderlabs/rudder-server/commit/cb334126a4b7646ae8990db87c97fa52d9f65cce))
* trim down error responses stored in job status to a maximum of 10KB ([#4166](https://github.com/rudderlabs/rudder-server/issues/4166)) ([44f7456](https://github.com/rudderlabs/rudder-server/commit/44f745616f5fdb9586e32fad435baef32817dfe0))
* uncomment clickhouse integration test ([#4156](https://github.com/rudderlabs/rudder-server/issues/4156)) ([554acfa](https://github.com/rudderlabs/rudder-server/commit/554acfa0b96b501e8e439ef4a5885d880863b806))

## [1.17.3](https://github.com/rudderlabs/rudder-server/compare/v1.17.2...v1.17.3) (2023-12-05)


### Bug Fixes

* source no pending jobs ([#4197](https://github.com/rudderlabs/rudder-server/issues/4197)) ([221d7da](https://github.com/rudderlabs/rudder-server/commit/221d7da5c369fc1ba1e6eb4eb7cf7639072ccbe7))

## [1.17.2](https://github.com/rudderlabs/rudder-server/compare/v1.17.1...v1.17.2) (2023-11-20)


### Bug Fixes

* gateway responds with http status 500 and body pq: invalid byte sequence for encoding UTF8: 0x00 ([#4161](https://github.com/rudderlabs/rudder-server/issues/4161)) ([2c168ef](https://github.com/rudderlabs/rudder-server/commit/2c168ef96308443206ec93e3527f401de1431eb4))

## [1.17.1](https://github.com/rudderlabs/rudder-server/compare/v1.17.0...v1.17.1) (2023-11-17)


### Miscellaneous

* revert data bricks sql client to 1.4.0 ([#4157](https://github.com/rudderlabs/rudder-server/issues/4157)) ([c42f289](https://github.com/rudderlabs/rudder-server/commit/c42f289d3efe6f864755aa5e9f3f4b97a8230bc2))

## [1.17.0](https://github.com/rudderlabs/rudder-server/compare/v1.16.2...v1.17.0) (2023-11-14)


### Features

* introducing warehouse repo withTx ([#4042](https://github.com/rudderlabs/rudder-server/issues/4042)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* ketch consent manager cloud mode filtering ([#4077](https://github.com/rudderlabs/rudder-server/issues/4077)) ([47b2f92](https://github.com/rudderlabs/rudder-server/commit/47b2f922b8bffccb52d31ba804340baa0574e7fb))
* new event type - record ([#3879](https://github.com/rudderlabs/rudder-server/issues/3879)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* new event type - record ([#3879](https://github.com/rudderlabs/rudder-server/issues/3879)) ([ecae511](https://github.com/rudderlabs/rudder-server/commit/ecae51111d06bf75f2a65c3cc26420f14048504b))
* new sources endpoints ([#4076](https://github.com/rudderlabs/rudder-server/issues/4076)) ([07a7db3](https://github.com/rudderlabs/rudder-server/commit/07a7db3d14138dae449052604915d13b53df1c90))
* new transformer service to fetch and serve transformer features ([#4007](https://github.com/rudderlabs/rudder-server/issues/4007)) ([f95fa51](https://github.com/rudderlabs/rudder-server/commit/f95fa5145939a67d9ef2849bcdf60285d7b200ca))
* **router:** disable event order for users with event volume above threshold ([#4067](https://github.com/rudderlabs/rudder-server/issues/4067)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* **router:** disable event order for users with event volume above threshold ([#4067](https://github.com/rudderlabs/rudder-server/issues/4067)) ([266a256](https://github.com/rudderlabs/rudder-server/commit/266a256ed01329c127bed218dabf289eec95ee35))
* track event delivery stats ([#3974](https://github.com/rudderlabs/rudder-server/issues/3974)) ([24294a8](https://github.com/rudderlabs/rudder-server/commit/24294a864bb969c2fecd731f8d717c7d2bccfc18))


### Bug Fixes

* **destination:** oauth stats prefix ([#4033](https://github.com/rudderlabs/rudder-server/issues/4033)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* don't send error in stats ([#4055](https://github.com/rudderlabs/rudder-server/issues/4055)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* error index sortKey filter based test ([#4102](https://github.com/rudderlabs/rudder-server/issues/4102)) ([836b0f0](https://github.com/rudderlabs/rudder-server/commit/836b0f0a46eaf721a295f41fde66ec0823407a0e))
* invalid input syntax for type json for table esch_job_status ([#4090](https://github.com/rudderlabs/rudder-server/issues/4090)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* minio heathcheck ([#4068](https://github.com/rudderlabs/rudder-server/issues/4068)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* sanitize messageID from \u0000 and irregular utf8 runes ([#4063](https://github.com/rudderlabs/rudder-server/issues/4063)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* webhook source transformation failed with error: cannot find module ([#4120](https://github.com/rudderlabs/rudder-server/issues/4120)) ([f4686aa](https://github.com/rudderlabs/rudder-server/commit/f4686aa1de36ec2138a03350a45c9600e12fb882))


### Miscellaneous

* adapt health.WaitUntilReady ([#4081](https://github.com/rudderlabs/rudder-server/issues/4081)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* apk usage in Dockerfile ([#3835](https://github.com/rudderlabs/rudder-server/issues/3835)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* **deps:** bump cloud.google.com/go/bigquery from 1.55.0 to 1.56.0 ([#4039](https://github.com/rudderlabs/rudder-server/issues/4039)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* **deps:** bump cloud.google.com/go/bigquery from 1.56.0 to 1.57.1 ([#4085](https://github.com/rudderlabs/rudder-server/issues/4085)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* **deps:** bump cloud.google.com/go/storage from 1.33.0 to 1.34.1 ([#4086](https://github.com/rudderlabs/rudder-server/issues/4086)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* **deps:** bump github.com/apache/pulsar-client-go from 0.11.0 to 0.11.1 ([#4097](https://github.com/rudderlabs/rudder-server/issues/4097)) ([476f223](https://github.com/rudderlabs/rudder-server/commit/476f2237205ef8ed92dc0a0f1d3b46890dc00009))
* **deps:** bump github.com/databricks/databricks-sql-go from 1.4.0 to 1.5.1 ([#4084](https://github.com/rudderlabs/rudder-server/issues/4084)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* **deps:** bump github.com/onsi/gomega from 1.27.10 to 1.29.0 ([#4038](https://github.com/rudderlabs/rudder-server/issues/4038)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* **deps:** bump github.com/oschwald/maxminddb-golang from 1.11.0 to 1.12.0 ([#4073](https://github.com/rudderlabs/rudder-server/issues/4073)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* **deps:** bump github.com/redis/go-redis/v9 from 9.1.0 to 9.3.0 ([#4074](https://github.com/rudderlabs/rudder-server/issues/4074)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* **deps:** bump github.com/segmentio/kafka-go from 0.4.42 to 0.4.44 ([#4083](https://github.com/rudderlabs/rudder-server/issues/4083)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* **deps:** bump github.com/tidwall/gjson from 1.16.0 to 1.17.0 ([#4035](https://github.com/rudderlabs/rudder-server/issues/4035)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* **deps:** bump go.etcd.io/etcd/client/v3 from 3.5.9 to 3.5.10 ([#4036](https://github.com/rudderlabs/rudder-server/issues/4036)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* **deps:** bump golang.org/x/sync from 0.4.0 to 0.5.0 ([#4095](https://github.com/rudderlabs/rudder-server/issues/4095)) ([4b5e926](https://github.com/rudderlabs/rudder-server/commit/4b5e926cc916ff8e72141b1b86ba08ed0509861e))
* **deps:** bump google.golang.org/api from 0.148.0 to 0.149.0 ([#4072](https://github.com/rudderlabs/rudder-server/issues/4072)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* **deps:** bump google.golang.org/grpc from 1.58.3 to 1.59.0 ([#4075](https://github.com/rudderlabs/rudder-server/issues/4075)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* have processor's rsources dropped stats to include only source info and not destination ([#4087](https://github.com/rudderlabs/rudder-server/issues/4087)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* increasing retries for health check for trino ([#4105](https://github.com/rudderlabs/rudder-server/issues/4105)) ([4e4adcf](https://github.com/rudderlabs/rudder-server/commit/4e4adcfcaecce201bee270535946e244c3b8487b))
* meaningful name for receivers ([#4064](https://github.com/rudderlabs/rudder-server/issues/4064)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* minor formatting changes ([#4079](https://github.com/rudderlabs/rudder-server/issues/4079)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* minor processor cleanup ([#3876](https://github.com/rudderlabs/rudder-server/issues/3876)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* remove apply hot fixes to master action ([#4054](https://github.com/rudderlabs/rudder-server/issues/4054)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* remove panic and trigger full update on incremental update failure ([#4109](https://github.com/rudderlabs/rudder-server/issues/4109)) ([fcb7e87](https://github.com/rudderlabs/rudder-server/commit/fcb7e87f5511dbed8562a1efff75aeae06435474))
* remove workspace ack in multitenant setup [PIPE-474] ([#4066](https://github.com/rudderlabs/rudder-server/issues/4066)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* revert append vs merge ([#4129](https://github.com/rudderlabs/rudder-server/issues/4129)) ([9c860c6](https://github.com/rudderlabs/rudder-server/commit/9c860c6f7964fb111264061a8ebd7ac7630820a5))
* set gw rate limits at event level ([#4069](https://github.com/rudderlabs/rudder-server/issues/4069)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* sources async job ([#4008](https://github.com/rudderlabs/rudder-server/issues/4008)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* split state machine ([#4058](https://github.com/rudderlabs/rudder-server/issues/4058)) ([11efbd3](https://github.com/rudderlabs/rudder-server/commit/11efbd3c214c5b839ac5c60ed9532f3e089ecff6))
* state for uploads ([#4057](https://github.com/rudderlabs/rudder-server/issues/4057)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* support generic rules to have routers drain events ([#3856](https://github.com/rudderlabs/rudder-server/issues/3856)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* upgrade net library ([#4065](https://github.com/rudderlabs/rudder-server/issues/4065)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* uploads default logFields and repo load files queries ([#4089](https://github.com/rudderlabs/rudder-server/issues/4089)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* uploads updates ([#4045](https://github.com/rudderlabs/rudder-server/issues/4045)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* use latest dependencies for tests ([#4092](https://github.com/rudderlabs/rudder-server/issues/4092)) ([6973c75](https://github.com/rudderlabs/rudder-server/commit/6973c7557afc526b44614c427da00847044e9ec8))
* use latest dependencies for tests ([#4092](https://github.com/rudderlabs/rudder-server/issues/4092)) ([d76bdb9](https://github.com/rudderlabs/rudder-server/commit/d76bdb949de9c0d4742cea024e604b4153d7cdcb))

## [1.16.3](https://github.com/rudderlabs/rudder-server/compare/v1.16.2...v1.16.3) (2023-11-09)


### Bug Fixes

* error index sortKey filter based test ([#4102](https://github.com/rudderlabs/rudder-server/issues/4102)) ([836b0f0](https://github.com/rudderlabs/rudder-server/commit/836b0f0a46eaf721a295f41fde66ec0823407a0e))


### Miscellaneous

* remove panic and trigger full update on incremental update failure ([#4109](https://github.com/rudderlabs/rudder-server/issues/4109)) ([92e0918](https://github.com/rudderlabs/rudder-server/commit/92e091878d5ed8d4023aefa8c57c5327494ffd06))

## [1.16.2](https://github.com/rudderlabs/rudder-server/compare/v1.16.1...v1.16.2) (2023-11-08)


### Bug Fixes

* preferAppend defaults to false if not defined ([#4098](https://github.com/rudderlabs/rudder-server/issues/4098)) ([941caba](https://github.com/rudderlabs/rudder-server/commit/941cabad94b95da64f1045f119a64fc014263698))

## [1.16.1](https://github.com/rudderlabs/rudder-server/compare/v1.16.0...v1.16.1) (2023-11-06)


### Bug Fixes

* sorting key for error indexing during parquet ([#4078](https://github.com/rudderlabs/rudder-server/issues/4078)) ([a029a81](https://github.com/rudderlabs/rudder-server/commit/a029a81b76e910990a8af89b559be8ede2c1ed9c))

## [1.16.0](https://github.com/rudderlabs/rudder-server/compare/v1.15.1...v1.16.0) (2023-10-31)


### Features

* error index reporting implementation ([#3948](https://github.com/rudderlabs/rudder-server/issues/3948)) ([51220da](https://github.com/rudderlabs/rudder-server/commit/51220da8fb3bb461e92584ec78304393bf26c563))
* grpc middleware for stats ([#4030](https://github.com/rudderlabs/rudder-server/issues/4030)) ([a524cbc](https://github.com/rudderlabs/rudder-server/commit/a524cbcc2d3bb7b7eb5322b2c15fc9975df20844))
* introduce pagination in failed-keys endpoint ([#3967](https://github.com/rudderlabs/rudder-server/issues/3967)) ([aa8044a](https://github.com/rudderlabs/rudder-server/commit/aa8044ac4159a3af2dc4dc280f71a6138ff57b83))
* introducing chi middleware for warehouse ([#4010](https://github.com/rudderlabs/rudder-server/issues/4010)) ([4d9f9b3](https://github.com/rudderlabs/rudder-server/commit/4d9f9b3cec78a858490def23e8f18b30ad255e95))
* oauth access denied handling ([#3960](https://github.com/rudderlabs/rudder-server/issues/3960)) ([a53a127](https://github.com/rudderlabs/rudder-server/commit/a53a127cb63498575fa9f1c06375444c4a01e71f))
* **processor:** added ability for geolocation enrichment during pipeline processing ([#3866](https://github.com/rudderlabs/rudder-server/issues/3866)) ([28497cf](https://github.com/rudderlabs/rudder-server/commit/28497cf690e285406987d6abb7d9cb0f168c0408))
* push error index metadata ([#4002](https://github.com/rudderlabs/rudder-server/issues/4002)) ([72423dd](https://github.com/rudderlabs/rudder-server/commit/72423dd45277ff44f593b7673c12ffa48c9e68fa))
* report failed messages in processor, router and batchrouter ([#3914](https://github.com/rudderlabs/rudder-server/issues/3914)) ([51220da](https://github.com/rudderlabs/rudder-server/commit/51220da8fb3bb461e92584ec78304393bf26c563))
* use append vs merge option from backend config ([#3965](https://github.com/rudderlabs/rudder-server/issues/3965)) ([6d2db45](https://github.com/rudderlabs/rudder-server/commit/6d2db454218ac53cd87b43c21fcfbedf37758e50))


### Bug Fixes

* add error log for reporting metrics ([#3978](https://github.com/rudderlabs/rudder-server/issues/3978)) ([0963193](https://github.com/rudderlabs/rudder-server/commit/0963193913b0426acca2d53637094352a880eb8c))
* config for stash payload limit ([#4001](https://github.com/rudderlabs/rudder-server/issues/4001)) ([f4c93ce](https://github.com/rudderlabs/rudder-server/commit/f4c93ce9547b09a8db1932379fc6ae75d08ea56b))
* corrupted rsources stats captured by processor for dropped jobs ([#3999](https://github.com/rudderlabs/rudder-server/issues/3999)) ([e74cd7d](https://github.com/rudderlabs/rudder-server/commit/e74cd7d65fedb619e716051435cc9315570ec0c3))
* error index filtering for timestamp fields use int64 ([#4062](https://github.com/rudderlabs/rudder-server/issues/4062)) ([17590a6](https://github.com/rudderlabs/rudder-server/commit/17590a60210e2fbeeed4673d64602daa8ff7aee7))
* flaky validations tests ([#4012](https://github.com/rudderlabs/rudder-server/issues/4012)) ([3b157e3](https://github.com/rudderlabs/rudder-server/commit/3b157e32f6244d78df7e9ec6767e164d08da07bb))
* invalid memory address or nil pointer dereference in googlecloudfunction ([#4003](https://github.com/rudderlabs/rudder-server/issues/4003)) ([37690ed](https://github.com/rudderlabs/rudder-server/commit/37690ede22bc4bfabdcb942375bbf653cbd9a405))
* merge error blocks in gcf ([#4004](https://github.com/rudderlabs/rudder-server/issues/4004)) ([03a4c26](https://github.com/rudderlabs/rudder-server/commit/03a4c269bf083e5937fdd0ee49e6d329621529ba))
* update error parsing of eloqua ([#3996](https://github.com/rudderlabs/rudder-server/issues/3996)) ([e74cd7d](https://github.com/rudderlabs/rudder-server/commit/e74cd7d65fedb619e716051435cc9315570ec0c3))
* validations tests ([3b157e3](https://github.com/rudderlabs/rudder-server/commit/3b157e32f6244d78df7e9ec6767e164d08da07bb))


### Miscellaneous

* add workspaceID to router discarded stats ([#3977](https://github.com/rudderlabs/rudder-server/issues/3977)) ([51220da](https://github.com/rudderlabs/rudder-server/commit/51220da8fb3bb461e92584ec78304393bf26c563))
* advertise gzip support to transformer through X-Feature-Gzip-Support header ([#3990](https://github.com/rudderlabs/rudder-server/issues/3990)) ([10c0ffe](https://github.com/rudderlabs/rudder-server/commit/10c0ffe63c7d472112e3316bd05157b85a2dccc5))
* avoid using global conf during tests ([#4046](https://github.com/rudderlabs/rudder-server/issues/4046)) ([4e3d477](https://github.com/rudderlabs/rudder-server/commit/4e3d477029ec0f93c1ce0965e0c74d3e52b33325))
* bump rudder-go-kit to 1.16.2 ([#4026](https://github.com/rudderlabs/rudder-server/issues/4026)) ([be29d5b](https://github.com/rudderlabs/rudder-server/commit/be29d5b8e39c0193e133e1a15fd7621e490dadb9))
* collect only drained failed keys at router ([#3930](https://github.com/rudderlabs/rudder-server/issues/3930)) ([51220da](https://github.com/rudderlabs/rudder-server/commit/51220da8fb3bb461e92584ec78304393bf26c563))
* **deps:** bump github.com/confluentinc/confluent-kafka-go/v2 from 2.2.0 to 2.3.0 ([#4024](https://github.com/rudderlabs/rudder-server/issues/4024)) ([5192a09](https://github.com/rudderlabs/rudder-server/commit/5192a093429620101e6eb4e3c9cc25eb729c7d22))
* **deps:** bump github.com/google/uuid from 1.3.1 to 1.4.0 ([#4022](https://github.com/rudderlabs/rudder-server/issues/4022)) ([a4dd910](https://github.com/rudderlabs/rudder-server/commit/a4dd910e39c5982de4f748fe671474783aca73e1))
* **deps:** bump github.com/hashicorp/golang-lru/v2 from 2.0.6 to 2.0.7 ([#4023](https://github.com/rudderlabs/rudder-server/issues/4023)) ([8e0796a](https://github.com/rudderlabs/rudder-server/commit/8e0796a7b32dd9bf0be3508453e7cf141417a6d7))
* **deps:** bump github.com/rs/cors from 1.10.0 to 1.10.1 ([#4017](https://github.com/rudderlabs/rudder-server/issues/4017)) ([4010776](https://github.com/rudderlabs/rudder-server/commit/4010776763f8712265e758c538ed5f6322e65209))
* **deps:** bump github.com/snowflakedb/gosnowflake from 1.6.24 to 1.6.25 ([#4025](https://github.com/rudderlabs/rudder-server/issues/4025)) ([43add27](https://github.com/rudderlabs/rudder-server/commit/43add27fd1d059a64adca25b47801e4de0042020))
* **deps:** bump github.com/trinodb/trino-go-client from 0.312.0 to 0.313.0 ([#4016](https://github.com/rudderlabs/rudder-server/issues/4016)) ([1ee9f56](https://github.com/rudderlabs/rudder-server/commit/1ee9f56badacdda32bbe840cafe098cc79026aa7))
* **deps:** bump go.uber.org/goleak from 1.2.1 to 1.3.0 ([#4019](https://github.com/rudderlabs/rudder-server/issues/4019)) ([f9c9615](https://github.com/rudderlabs/rudder-server/commit/f9c961594c8130d40ff9e17c6af0eb565a1364e7))
* **deps:** bump google.golang.org/grpc from 1.58.2 to 1.58.3 ([#4011](https://github.com/rudderlabs/rudder-server/issues/4011)) ([3840612](https://github.com/rudderlabs/rudder-server/commit/3840612009152612c9f34d1a5640829e846d4f6a))
* enable errcheck and unparam linters for warehouse ([#3970](https://github.com/rudderlabs/rudder-server/issues/3970)) ([51220da](https://github.com/rudderlabs/rudder-server/commit/51220da8fb3bb461e92584ec78304393bf26c563))
* error index reporter improvements ([#3994](https://github.com/rudderlabs/rudder-server/issues/3994)) ([55f0737](https://github.com/rudderlabs/rudder-server/commit/55f0737b25f0084141b879f5d038851b9c295c01))
* fix remove warehouse jobs panic ([#3982](https://github.com/rudderlabs/rudder-server/issues/3982)) ([6e0729c](https://github.com/rudderlabs/rudder-server/commit/6e0729c571c05f0d0ecdc5eff405e640756094e3))
* flaky error index report test ([#3988](https://github.com/rudderlabs/rudder-server/issues/3988)) ([9b7157f](https://github.com/rudderlabs/rudder-server/commit/9b7157f2abfe0f5c6f121dc6ce1b0750bd598ade))
* flaky tests ([#3989](https://github.com/rudderlabs/rudder-server/issues/3989)) ([4db35e9](https://github.com/rudderlabs/rudder-server/commit/4db35e986223a27f532f0990b515305d8293d129))
* flaky validations test ([#4027](https://github.com/rudderlabs/rudder-server/issues/4027)) ([3ee4c7b](https://github.com/rudderlabs/rudder-server/commit/3ee4c7b471943dbe4b551db2cd7c26ae6fccd7ea))
* go kit v1.16.0 ([#4014](https://github.com/rudderlabs/rudder-server/issues/4014)) ([f200683](https://github.com/rudderlabs/rudder-server/commit/f200683a81ed195916aea94b78709b2ff8120d8c))
* increase archiver postgres shm size ([#4040](https://github.com/rudderlabs/rudder-server/issues/4040)) ([bd855f6](https://github.com/rudderlabs/rudder-server/commit/bd855f67c0d366c940faab8e4372816e2d44fa7d))
* migrate to minio resource from rudder-go kit ([#4028](https://github.com/rudderlabs/rudder-server/issues/4028)) ([3ba0260](https://github.com/rudderlabs/rudder-server/commit/3ba026085338ebfe60f1444c87844fa9d932b4e1))
* minor scheduler cleanup ([#4032](https://github.com/rudderlabs/rudder-server/issues/4032)) ([2cc9470](https://github.com/rudderlabs/rudder-server/commit/2cc9470b46e5110b1fcceaabe33f8f761d2cd815))
* minor tunneling cleanup ([#4034](https://github.com/rudderlabs/rudder-server/issues/4034)) ([877eb70](https://github.com/rudderlabs/rudder-server/commit/877eb70b0f60501e4c995937bba60629dd22282e))
* replace golang.org/x/exp/slices to slices ([#4031](https://github.com/rudderlabs/rudder-server/issues/4031)) ([f014c01](https://github.com/rudderlabs/rudder-server/commit/f014c01acc772dab8724365fd78caea10e5eb424))
* replace varcheck and deadcode with  unused linter ([#3968](https://github.com/rudderlabs/rudder-server/issues/3968)) ([51220da](https://github.com/rudderlabs/rudder-server/commit/51220da8fb3bb461e92584ec78304393bf26c563))
* scheduler cleanup: avoid globals ([2cc9470](https://github.com/rudderlabs/rudder-server/commit/2cc9470b46e5110b1fcceaabe33f8f761d2cd815))
* track long-running transformations in processor ([#3976](https://github.com/rudderlabs/rudder-server/issues/3976)) ([51220da](https://github.com/rudderlabs/rudder-server/commit/51220da8fb3bb461e92584ec78304393bf26c563))
* tunneling cleanup ([877eb70](https://github.com/rudderlabs/rudder-server/commit/877eb70b0f60501e4c995937bba60629dd22282e))
* upgrade go version to 1.21.3 ([#3973](https://github.com/rudderlabs/rudder-server/issues/3973)) ([11c3f28](https://github.com/rudderlabs/rudder-server/commit/11c3f28127467c7de67881ae5c257b1ee6e53524))
* upgrade golangci-lint ([#4029](https://github.com/rudderlabs/rudder-server/issues/4029)) ([554a04a](https://github.com/rudderlabs/rudder-server/commit/554a04abc342f500c0284c4a1b6fbb0535d7708a))
* upgrade urfave/cli v2 for rudder-cli ([#3980](https://github.com/rudderlabs/rudder-server/issues/3980)) ([d0d99bc](https://github.com/rudderlabs/rudder-server/commit/d0d99bcba31286a780dc734dbe924d6d86945bba))
* use a normalised data model for storing failed keys ([#3961](https://github.com/rudderlabs/rudder-server/issues/3961)) ([aa8044a](https://github.com/rudderlabs/rudder-server/commit/aa8044ac4159a3af2dc4dc280f71a6138ff57b83))

## [1.15.4](https://github.com/rudderlabs/rudder-server/compare/v1.15.3...v1.15.4) (2023-10-23)


### Bug Fixes

* invalid memory address or nil pointer dereference in googlecloudfunction ([#4003](https://github.com/rudderlabs/rudder-server/issues/4003)) ([ccb6068](https://github.com/rudderlabs/rudder-server/commit/ccb606876b4b487bf6eb33a489e6aee6aba5fb89))

## [1.15.3](https://github.com/rudderlabs/rudder-server/compare/v1.15.2...v1.15.3) (2023-10-19)


### Bug Fixes

* corrupted rsources stats captured by processor for dropped jobs ([#3999](https://github.com/rudderlabs/rudder-server/issues/3999)) ([e7b829d](https://github.com/rudderlabs/rudder-server/commit/e7b829d0565dcba3b902208c30727c7a23a6c2e8))
* update error parsing of eloqua ([#3996](https://github.com/rudderlabs/rudder-server/issues/3996)) ([978c292](https://github.com/rudderlabs/rudder-server/commit/978c292605b2cafa8b74408ff8cd1959b3b59503))

## [1.15.2](https://github.com/rudderlabs/rudder-server/compare/v1.15.1...v1.15.2) (2023-10-18)


### Miscellaneous

* advertise gzip support to transformer through X-Feature-Gzip-Support header ([#3990](https://github.com/rudderlabs/rudder-server/issues/3990)) ([bce584d](https://github.com/rudderlabs/rudder-server/commit/bce584dea5a139e63451af5447da07563465570b))

## [1.15.1](https://github.com/rudderlabs/rudder-server/compare/v1.15.0...v1.15.1) (2023-10-13)


### Bug Fixes

* create schema before even fetching for deltalake ([#3971](https://github.com/rudderlabs/rudder-server/issues/3971)) ([50f9758](https://github.com/rudderlabs/rudder-server/commit/50f9758a826ae975c165b0cafbc13c269acb6080))


### Miscellaneous

* send filtered events in ut as dropped ([#3972](https://github.com/rudderlabs/rudder-server/issues/3972)) ([b7590d2](https://github.com/rudderlabs/rudder-server/commit/b7590d21b02e6cd38fa06df5eac61a07a57e4c30))

## [1.15.0](https://github.com/rudderlabs/rudder-server/compare/v1.14.0...v1.15.0) (2023-10-11)


### Features

* add gzip bodyFormat support ([#3904](https://github.com/rudderlabs/rudder-server/issues/3904)) ([b050450](https://github.com/rudderlabs/rudder-server/commit/b050450cd02202f7d27c58d267f9c53b3bb64657))
* added flags for event audit ([#3859](https://github.com/rudderlabs/rudder-server/issues/3859)) ([890ca68](https://github.com/rudderlabs/rudder-server/commit/890ca68ea983e436e08a9f11afc1bd89ce7d428e))
* filter events support ([#3882](https://github.com/rudderlabs/rudder-server/issues/3882)) ([7ead8a9](https://github.com/rudderlabs/rudder-server/commit/7ead8a9e488033dab863554a9e0f8dedfe53ed86))
* health dashboard ([#3906](https://github.com/rudderlabs/rudder-server/issues/3906)) ([dbd4ea6](https://github.com/rudderlabs/rudder-server/commit/dbd4ea6d1928fb4c9786ad6caef14620a7907562))


### Bug Fixes

* access_denied error handling for OAuth destinations ([#3853](https://github.com/rudderlabs/rudder-server/issues/3853)) ([0d30d3b](https://github.com/rudderlabs/rudder-server/commit/0d30d3b37fa1bef9a7cd8d11fd2deb9f481c3a51))
* change jobsdb pathPrefix config ([a747653](https://github.com/rudderlabs/rudder-server/commit/a7476537817a636da828cb02ce6e13356ab0c06d))
* event schema versions without a sample event ([#3913](https://github.com/rudderlabs/rudder-server/issues/3913)) ([ea92a2e](https://github.com/rudderlabs/rudder-server/commit/ea92a2e604abb1978f9c2b0ed96ac4b55855d4af))
* googlecloudfunction destination implementation and refactor code ([#3907](https://github.com/rudderlabs/rudder-server/issues/3907)) ([44f5c23](https://github.com/rudderlabs/rudder-server/commit/44f5c238aea21902beb2a23bae17455bf23bf1a4))
* increasing default marketo bulk upload timeout ([#3940](https://github.com/rudderlabs/rudder-server/issues/3940)) ([bd9166b](https://github.com/rudderlabs/rudder-server/commit/bd9166b55a6310249c2a1c78a3040f05e284992d))
* increasing default marketo upload timeout ([bd9166b](https://github.com/rudderlabs/rudder-server/commit/bd9166b55a6310249c2a1c78a3040f05e284992d))
* invalid JobsDB.backup.pathPrefix configuration ([#3921](https://github.com/rudderlabs/rudder-server/issues/3921)) ([a747653](https://github.com/rudderlabs/rudder-server/commit/a7476537817a636da828cb02ce6e13356ab0c06d))
* replay request fails with 400 - request neither has anonymousId nor userId ([#3911](https://github.com/rudderlabs/rudder-server/issues/3911)) ([85adbbf](https://github.com/rudderlabs/rudder-server/commit/85adbbf586ef4aefb617ba9b428e304fe1d4458b))
* revert fixes for access_denied error handling for OAuth destinations ([#3853](https://github.com/rudderlabs/rudder-server/issues/3853)) ([#3959](https://github.com/rudderlabs/rudder-server/issues/3959)) ([247414b](https://github.com/rudderlabs/rudder-server/commit/247414b6684164f7fdc8b50d13a59d502434905a))
* router transformer client fails with error connect: cannot assign requested address ([#3898](https://github.com/rudderlabs/rudder-server/issues/3898)) ([f6c51b7](https://github.com/rudderlabs/rudder-server/commit/f6c51b7995d34368075f239ae0603a98e7842b19))
* rsources dropped jobs at processor ([#3905](https://github.com/rudderlabs/rudder-server/issues/3905)) ([1c4fc5e](https://github.com/rudderlabs/rudder-server/commit/1c4fc5e9ab96f14785d5cb36f70c7f6a5f45250f))
* set local schema when syncing from remote ([#3956](https://github.com/rudderlabs/rudder-server/issues/3956)) ([6dd93d4](https://github.com/rudderlabs/rudder-server/commit/6dd93d471bc11e7677c16ef1772d95e7c596828c))
* skip snakecasing for namespace if skipNamespaceSnakeCasing is set to true ([#3932](https://github.com/rudderlabs/rudder-server/issues/3932)) ([6da163b](https://github.com/rudderlabs/rudder-server/commit/6da163be3d0d777f07c18154085a6bd9cc386af4))
* test ssh ([#3915](https://github.com/rudderlabs/rudder-server/issues/3915)) ([36cdb44](https://github.com/rudderlabs/rudder-server/commit/36cdb44a64d72087f868ede95bcb4718e5e1c3da))
* use dedup on new records for deltalake ([#3927](https://github.com/rudderlabs/rudder-server/issues/3927)) ([9192975](https://github.com/rudderlabs/rudder-server/commit/91929753bec137f5b234f322e7dbce3cfea96c79))
* wh query types ([#3951](https://github.com/rudderlabs/rudder-server/issues/3951)) ([1e415e0](https://github.com/rudderlabs/rudder-server/commit/1e415e004e5c2b63560e9dc7b58290ae54076f14))


### Miscellaneous

* add rsources stats for dropped events at processor ([#3852](https://github.com/rudderlabs/rudder-server/issues/3852)) ([f5b8e7b](https://github.com/rudderlabs/rudder-server/commit/f5b8e7b4976945207ec0c011ed6d7fe30e1eb323))
* adding missing query types ([#3917](https://github.com/rudderlabs/rudder-server/issues/3917)) ([be24be3](https://github.com/rudderlabs/rudder-server/commit/be24be3251970d863f798fc1fcceb39abff44d24))
* app for warehouse ([#3862](https://github.com/rudderlabs/rudder-server/issues/3862)) ([5c9789f](https://github.com/rudderlabs/rudder-server/commit/5c9789fd5c5afb8e0a149cb96a90c8f351abb31f))
* applying 1.14.3 hotfixes to main branch ([#3926](https://github.com/rudderlabs/rudder-server/issues/3926)) ([e08decb](https://github.com/rudderlabs/rudder-server/commit/e08decba7cb101f10b94df2517f58c00e4c9fee3))
* backmerge 1.14.5 to master ([#3935](https://github.com/rudderlabs/rudder-server/issues/3935)) ([c7a485f](https://github.com/rudderlabs/rudder-server/commit/c7a485f0ef672919a20699d3d6c5bd7fe8de24d9))
* cleanup JobsDB.useSingleGetJobsQuery config option ([#3893](https://github.com/rudderlabs/rudder-server/issues/3893)) ([be0a62e](https://github.com/rudderlabs/rudder-server/commit/be0a62e40b9a09bc922b22fb65c01fb52cac4555))
* cleanup notifier ([#3867](https://github.com/rudderlabs/rudder-server/issues/3867)) ([98498ee](https://github.com/rudderlabs/rudder-server/commit/98498eed972a79016c9e531fc29abb9fa654ba6f))
* different router retry limits for sources jobs ([#3944](https://github.com/rudderlabs/rudder-server/issues/3944)) ([f13dbc3](https://github.com/rudderlabs/rudder-server/commit/f13dbc367225d89e249430dd7afa2054fecaecc2))
* empty batch payload ([#3947](https://github.com/rudderlabs/rudder-server/issues/3947)) ([1e20655](https://github.com/rudderlabs/rudder-server/commit/1e2065512ffe591cb9a22975319bb3e3b3da9c28))
* enable user deletion for supported destinations ([#3946](https://github.com/rudderlabs/rudder-server/issues/3946)) ([6ceb4e5](https://github.com/rudderlabs/rudder-server/commit/6ceb4e500914d29fbf7cca093fb711bb02ed4c1e))
* fix archiver test - inconsistent number of files ([#3902](https://github.com/rudderlabs/rudder-server/issues/3902)) ([01a0737](https://github.com/rudderlabs/rudder-server/commit/01a07370e23f28416eb0463a8d5870416f47b3ae))
* introduce load table total rows ([#3851](https://github.com/rudderlabs/rudder-server/issues/3851)) ([1fcabdd](https://github.com/rudderlabs/rudder-server/commit/1fcabddf9624fc12c5e3f1426320e0703856cc61))
* moving uploadSchema into UploadJob ([#3888](https://github.com/rudderlabs/rudder-server/issues/3888)) ([2a5547f](https://github.com/rudderlabs/rudder-server/commit/2a5547f8045ca4d4a0efcaeafaddda976cfe7bde))
* omit failedMessages from reporting json object ([#3936](https://github.com/rudderlabs/rudder-server/issues/3936)) ([0969b31](https://github.com/rudderlabs/rudder-server/commit/0969b31f75477969aa002267925ef98a75534850))
* populate error category ([#3949](https://github.com/rudderlabs/rudder-server/issues/3949)) ([37bbbbe](https://github.com/rudderlabs/rudder-server/commit/37bbbbea1faaba059269910d94ed912c65a4241c))
* reporting feature ([#3912](https://github.com/rudderlabs/rudder-server/issues/3912)) ([37b9cbc](https://github.com/rudderlabs/rudder-server/commit/37b9cbc13fe5ccc8dc4ba80edcc0302ef72ec2ff))
* rsources tests - postgres resources use different creds ([#3919](https://github.com/rudderlabs/rudder-server/issues/3919)) ([7ca721c](https://github.com/rudderlabs/rudder-server/commit/7ca721c1041d366471d97a9c357d200c776aea3a))
* sampling errors if no message in the batch succeeds ([#3918](https://github.com/rudderlabs/rudder-server/issues/3918)) ([69be777](https://github.com/rudderlabs/rudder-server/commit/69be7771069cb57e212a9b309ea20a7676c0574c))
* split warehouse package ([#3937](https://github.com/rudderlabs/rudder-server/issues/3937)) ([c94c953](https://github.com/rudderlabs/rudder-server/commit/c94c953ff672222248c07a4523f8eb0e90cf9676))
* support replay with new file format ([#3834](https://github.com/rudderlabs/rudder-server/issues/3834)) ([5c76185](https://github.com/rudderlabs/rudder-server/commit/5c7618595f03243e14fb2748926661d8d433e954))
* upgrade go mod replace versions ([#3880](https://github.com/rudderlabs/rudder-server/issues/3880)) ([3c3e407](https://github.com/rudderlabs/rudder-server/commit/3c3e407dba4234f528273662cc2e2e6007a47f8e))
* upgrade go mod replace versions ([#3880](https://github.com/rudderlabs/rudder-server/issues/3880)) ([5c3aefb](https://github.com/rudderlabs/rudder-server/commit/5c3aefbc9956f30bb62f5e79ca55072abf63475a))
* use common PAT instead of rudder-server-bot ([#3952](https://github.com/rudderlabs/rudder-server/issues/3952)) ([08d036e](https://github.com/rudderlabs/rudder-server/commit/08d036eed9f21dbae64169b555d6d7e4d350d2f4))
* use memoized payloadFunc for dedup ([#3780](https://github.com/rudderlabs/rudder-server/issues/3780)) ([74f5f11](https://github.com/rudderlabs/rudder-server/commit/74f5f11db024c9cdd40f09d78fd783924c54be55))
* use new reloadable config api for warehouse ([#3920](https://github.com/rudderlabs/rudder-server/issues/3920)) ([6f2b7b9](https://github.com/rudderlabs/rudder-server/commit/6f2b7b9a18225bce7c0837a137c9819302eda1fe))
* use publicly available transformer docker image ([#3916](https://github.com/rudderlabs/rudder-server/issues/3916)) ([5f3820f](https://github.com/rudderlabs/rudder-server/commit/5f3820f98058410ad3d62166a263863863746e95))
* use the new reloadable config api in reporting ([#3909](https://github.com/rudderlabs/rudder-server/issues/3909)) ([741fd74](https://github.com/rudderlabs/rudder-server/commit/741fd74b57ee104b9b0f7c314e034a965bd19684))
* warehouse schema race and cleanup ([#3900](https://github.com/rudderlabs/rudder-server/issues/3900)) ([61883be](https://github.com/rudderlabs/rudder-server/commit/61883bed00204c543153e75fbfda553142100651))

## [1.14.6](https://github.com/rudderlabs/rudder-server/compare/v1.14.5...v1.14.6) (2023-10-04)


### Bug Fixes

* skip snakecasing for namespace if skipNamespaceSnakeCasing is set to true ([#3932](https://github.com/rudderlabs/rudder-server/issues/3932)) ([8b3cb32](https://github.com/rudderlabs/rudder-server/commit/8b3cb3282b002908da15b998ab6cc01ed44e6241))

## [1.14.5](https://github.com/rudderlabs/rudder-server/compare/v1.14.4...v1.14.5) (2023-10-03)


### Miscellaneous

* fix backup prefix ([#3933](https://github.com/rudderlabs/rudder-server/issues/3933)) ([206e20e](https://github.com/rudderlabs/rudder-server/commit/206e20ee679c51dee7fca87445ee55b3ea04b424))

## [1.14.4](https://github.com/rudderlabs/rudder-server/compare/v1.14.3...v1.14.4) (2023-09-29)


### Bug Fixes

* use dedup on new records for deltalake ([#3927](https://github.com/rudderlabs/rudder-server/issues/3927)) ([5656ab3](https://github.com/rudderlabs/rudder-server/commit/5656ab3f68dd58e332b68d45f21d1965594ef479))

## [1.14.3](https://github.com/rudderlabs/rudder-server/compare/v1.14.2...v1.14.3) (2023-09-28)


### Miscellaneous

* added flags for event audit ([#3924](https://github.com/rudderlabs/rudder-server/issues/3924)) ([6908b0a](https://github.com/rudderlabs/rudder-server/commit/6908b0a03df8c59fd1c22c312a825cb62abdab3d))

## [1.14.2](https://github.com/rudderlabs/rudder-server/compare/v1.14.1...v1.14.2) (2023-09-25)


### Bug Fixes

* googlecloudfunction destination implementation and refactor code ([#3907](https://github.com/rudderlabs/rudder-server/issues/3907)) ([0676b0a](https://github.com/rudderlabs/rudder-server/commit/0676b0a70e26d70e1fcb4aeb7fc34c3a258b23ef))

## [1.14.1](https://github.com/rudderlabs/rudder-server/compare/v1.14.0...v1.14.1) (2023-09-21)


### Bug Fixes

* router transformer client fails with error connect: cannot assign requested address ([#3898](https://github.com/rudderlabs/rudder-server/issues/3898)) ([1cb5d5d](https://github.com/rudderlabs/rudder-server/commit/1cb5d5d725c8c8b84a66129e6d05a02ace9ff2c6))

## [1.14.0](https://github.com/rudderlabs/rudder-server/compare/v1.13.0...v1.14.0) (2023-09-20)


### Features

* onboard bulk upload destination eloqua   ([#3779](https://github.com/rudderlabs/rudder-server/issues/3779)) ([0a9954d](https://github.com/rudderlabs/rudder-server/commit/0a9954dee1163eadbea206a08ff80623217a5e4a))
* onboard destination google cloud function ([#3794](https://github.com/rudderlabs/rudder-server/issues/3794)) ([3b616a5](https://github.com/rudderlabs/rudder-server/commit/3b616a5f36478dd98d284de2072a6205cf2550da))


### Bug Fixes

* detected illegal job sequence during barrier enter/wait ([#3881](https://github.com/rudderlabs/rudder-server/issues/3881)) ([7891da3](https://github.com/rudderlabs/rudder-server/commit/7891da36bb62284ecbe5080ee798940b8f064f69))
* error message for deltalake during test connection ([#3883](https://github.com/rudderlabs/rudder-server/issues/3883)) ([1fa2f45](https://github.com/rudderlabs/rudder-server/commit/1fa2f45bf26981bff5552cb9c775f81e5ada7629))
* error while cleaning up old jobs: sql: no rows in result set ([#3850](https://github.com/rudderlabs/rudder-server/issues/3850)) ([1f87a26](https://github.com/rudderlabs/rudder-server/commit/1f87a261bd616a1961c8ed95f172be3d38f18eac))
* jobsdb ds max table size ([#3887](https://github.com/rudderlabs/rudder-server/issues/3887)) ([38e604a](https://github.com/rudderlabs/rudder-server/commit/38e604a01429551edee4dcb19ca34edafa059414))
* redis cluster mode ([#3831](https://github.com/rudderlabs/rudder-server/issues/3831)) ([3b90266](https://github.com/rudderlabs/rudder-server/commit/3b90266778dc99430823e7ef4c8fcf692c90f8ba))
* remove table name for load file ([#3837](https://github.com/rudderlabs/rudder-server/issues/3837)) ([3b90266](https://github.com/rudderlabs/rudder-server/commit/3b90266778dc99430823e7ef4c8fcf692c90f8ba))
* sample duplicate messagesids for snowflake ([#3884](https://github.com/rudderlabs/rudder-server/issues/3884)) ([b06dc36](https://github.com/rudderlabs/rudder-server/commit/b06dc3627b9749a8cb81845a1ca411a82bb2adf5))
* send reportedAt in milliseconds for error reporting ([#3857](https://github.com/rudderlabs/rudder-server/issues/3857)) ([7ec96c9](https://github.com/rudderlabs/rudder-server/commit/7ec96c96fa06d7a974f6b13786f65a6f4683a364))
* update error processing of eloqua ([#3877](https://github.com/rudderlabs/rudder-server/issues/3877)) ([c22f22e](https://github.com/rudderlabs/rudder-server/commit/c22f22e3a762a8f8cce15d92773fae3968d64a63))


### Miscellaneous

* add new logo ([#3865](https://github.com/rudderlabs/rudder-server/issues/3865)) ([7f290f4](https://github.com/rudderlabs/rudder-server/commit/7f290f41050efab19cb74ada29af264830b76155))
* add rudder-cli source and rm binaries ([#3872](https://github.com/rudderlabs/rudder-server/issues/3872)) ([c7ab148](https://github.com/rudderlabs/rudder-server/commit/c7ab148dfc20654d3ae751d0e4a7dec00abaea72))
* add stats for archiver ([#3836](https://github.com/rudderlabs/rudder-server/issues/3836)) ([3b90266](https://github.com/rudderlabs/rudder-server/commit/3b90266778dc99430823e7ef4c8fcf692c90f8ba))
* alerting on reports pileup  ([#3755](https://github.com/rudderlabs/rudder-server/issues/3755)) ([4bf9ce7](https://github.com/rudderlabs/rudder-server/commit/4bf9ce792a4bebde447be8772469a315420d9448))
* **batchrouter:** decouple upload frequency from main loop frequency ([#3889](https://github.com/rudderlabs/rudder-server/issues/3889)) ([e188b94](https://github.com/rudderlabs/rudder-server/commit/e188b9497a515fe133d51f10a7308d44fa9621c4))
* **batchrouter:** honour upload frequency when limitsReached if destination is failing ([#3874](https://github.com/rudderlabs/rudder-server/issues/3874)) ([ae989cd](https://github.com/rudderlabs/rudder-server/commit/ae989cd3db3c39b08197a9238611aaf6382123ba))
* better log message ([#3878](https://github.com/rudderlabs/rudder-server/issues/3878)) ([fcd6676](https://github.com/rudderlabs/rudder-server/commit/fcd667606dafc10e9b8c1fb40f2a7f2ee1600035))
* bump rudderlabs/rudder-go-kit from 0.15.7 to 0.15.8 ([#3863](https://github.com/rudderlabs/rudder-server/issues/3863)) ([785577d](https://github.com/rudderlabs/rudder-server/commit/785577dac7b6897e97c5aeff60d9a18eb13b4a33))
* check list permissions for replay ([#3873](https://github.com/rudderlabs/rudder-server/issues/3873)) ([fddbc0d](https://github.com/rudderlabs/rudder-server/commit/fddbc0dbd59c5005bfc968ccf883d2c1420988a0))
* cleanup grpc ([#3814](https://github.com/rudderlabs/rudder-server/issues/3814)) ([594828e](https://github.com/rudderlabs/rudder-server/commit/594828e8618df0cedff982ffaae36435afa50b9d))
* **deps:** bump github.com/aws/aws-sdk-go from 1.45.1 to 1.45.3 ([#3842](https://github.com/rudderlabs/rudder-server/issues/3842)) ([3b31818](https://github.com/rudderlabs/rudder-server/commit/3b31818b9d01ecfaab13b18cda41678f66455a1f))
* **deps:** bump github.com/rs/cors from 1.9.0 to 1.10.0 ([#3840](https://github.com/rudderlabs/rudder-server/issues/3840)) ([c1969e1](https://github.com/rudderlabs/rudder-server/commit/c1969e1c409a7a04071dc99f1167e81a46fac206))
* **deps:** bump github.com/rudderlabs/sql-tunnels from 0.1.4 to 0.1.5 ([#3841](https://github.com/rudderlabs/rudder-server/issues/3841)) ([a7136c5](https://github.com/rudderlabs/rudder-server/commit/a7136c535d25e0a7a0e31d5fe4986534c9dc5f86))
* **deps:** bump golang.org/x/oauth2 from 0.11.0 to 0.12.0 ([#3839](https://github.com/rudderlabs/rudder-server/issues/3839)) ([c4c49fe](https://github.com/rudderlabs/rudder-server/commit/c4c49fef80ee4016aab0f6e3d99684d822846b16))
* don't create custom destination clients for disabled destination ([#3885](https://github.com/rudderlabs/rudder-server/issues/3885)) ([aa07262](https://github.com/rudderlabs/rudder-server/commit/aa072627798bbc24bed1194b9de6d0c788821e8f))
* go-kit v0.15.9 ([#3864](https://github.com/rudderlabs/rudder-server/issues/3864)) ([60749af](https://github.com/rudderlabs/rudder-server/commit/60749afc88d4db59674f84d194de45d3eb8e8467))
* merge release 1.13.0 in main branch ([#3833](https://github.com/rudderlabs/rudder-server/issues/3833)) ([0e5a477](https://github.com/rudderlabs/rudder-server/commit/0e5a4770576b7631e2bc4b79056ce1850019b47a))
* new reloadable config in jobsdb ([#3868](https://github.com/rudderlabs/rudder-server/issues/3868)) ([2c655f9](https://github.com/rudderlabs/rudder-server/commit/2c655f9c1d6928da00cabaa5eebc36225be8dfb2))
* update joborderlog function ([#3848](https://github.com/rudderlabs/rudder-server/issues/3848)) ([3bfe354](https://github.com/rudderlabs/rudder-server/commit/3bfe354ae970680cfd78a5e4f8be9ca914156ffc))
* upgrade compose test ([#3847](https://github.com/rudderlabs/rudder-server/issues/3847)) ([3a34e06](https://github.com/rudderlabs/rudder-server/commit/3a34e066c2b48505f193ef78f411f48186d110a5))
* upgrade go version 1.21 ([#3838](https://github.com/rudderlabs/rudder-server/issues/3838)) ([a1075da](https://github.com/rudderlabs/rudder-server/commit/a1075da9f3db51a47fc6962b9249fff3300f3f88))
* uploader can append ([#3805](https://github.com/rudderlabs/rudder-server/issues/3805)) ([56ab090](https://github.com/rudderlabs/rudder-server/commit/56ab090aecca5d4b54e8d0490fea343932b633df))
* use new reloadable config api in processor and gateway ([#3875](https://github.com/rudderlabs/rudder-server/issues/3875)) ([b0576d6](https://github.com/rudderlabs/rudder-server/commit/b0576d66ebadf4fdb0dd9db9450e26eb59d1ee45))
* use new reloadable config api in router and batchrouter ([#3871](https://github.com/rudderlabs/rudder-server/issues/3871)) ([12f4d83](https://github.com/rudderlabs/rudder-server/commit/12f4d832f1d09d5ced9495b9057a702facff9681))
* use single query for getting jobs ([#3820](https://github.com/rudderlabs/rudder-server/issues/3820)) ([2aff3b2](https://github.com/rudderlabs/rudder-server/commit/2aff3b238a8f82e19a005b2f54056736637686e5))
* use structured logging in jobsdb backup ([#3786](https://github.com/rudderlabs/rudder-server/issues/3786)) ([d254bc2](https://github.com/rudderlabs/rudder-server/commit/d254bc2228df7258147349cde22dda2d6a9fb269))

## [1.13.2](https://github.com/rudderlabs/rudder-server/compare/v1.13.1...v1.13.2) (2023-09-12)


### Bug Fixes

* send reportedAt for error-reporting in milliseconds ([29ea342](https://github.com/rudderlabs/rudder-server/commit/29ea342939951cd39e14c5e921f7b4e23601b99c))
* send reportedAt in milliseconds for error reporting ([#3857](https://github.com/rudderlabs/rudder-server/issues/3857)) ([29ea342](https://github.com/rudderlabs/rudder-server/commit/29ea342939951cd39e14c5e921f7b4e23601b99c))


### Miscellaneous

* fix reporting tests ([b241a79](https://github.com/rudderlabs/rudder-server/commit/b241a79c487c3c83bd9c5d4038536f6418dda7f4))
* upgrade compose test ([#3847](https://github.com/rudderlabs/rudder-server/issues/3847)) ([8333c35](https://github.com/rudderlabs/rudder-server/commit/8333c353153f1fc9e378653abb41a6451f016a75))

## [1.13.1](https://github.com/rudderlabs/rudder-server/compare/v1.13.0...v1.13.1) (2023-09-06)


### Bug Fixes

* redis cluster mode ([#3831](https://github.com/rudderlabs/rudder-server/issues/3831)) ([3a5e974](https://github.com/rudderlabs/rudder-server/commit/3a5e97469f26ddec72eada47b0a460ff35d1c384))
* remove table name for load file ([#3837](https://github.com/rudderlabs/rudder-server/issues/3837)) ([54bf914](https://github.com/rudderlabs/rudder-server/commit/54bf9143053a2b10240bced430b9fd29510e8fb5))


### Miscellaneous

* add stats for archiver ([#3836](https://github.com/rudderlabs/rudder-server/issues/3836)) ([7b559a0](https://github.com/rudderlabs/rudder-server/commit/7b559a0c92924a95c2c7ebe16848655b3ea746fe))

## [1.13.0](https://github.com/rudderlabs/rudder-server/compare/v1.12.1...v1.13.0) (2023-09-05)


### Features

* archive jobs to object storage ([#3721](https://github.com/rudderlabs/rudder-server/issues/3721)) ([c65ded3](https://github.com/rudderlabs/rudder-server/commit/c65ded3fb0475ad1ad25d0b804bc784f8382ef69))
* snowflake appendmode ([#3745](https://github.com/rudderlabs/rudder-server/issues/3745)) ([2fc1389](https://github.com/rudderlabs/rudder-server/commit/2fc1389ee7ac32bcb028e720dee6abd17765f256))
* support `HSET` in redis ([#3768](https://github.com/rudderlabs/rudder-server/issues/3768)) ([fd2b341](https://github.com/rudderlabs/rudder-server/commit/fd2b3412295e2fbbbeef46e1d0bfcf66b13f5c32))


### Bug Fixes

* adding the poll failure response details to db ([#3826](https://github.com/rudderlabs/rudder-server/issues/3826)) ([f3d9d11](https://github.com/rudderlabs/rudder-server/commit/f3d9d11d4da3b7aad3137e091b27d76fc46abe4b))
* correct jobsdb table count stat ([#3808](https://github.com/rudderlabs/rudder-server/issues/3808)) ([ebc918e](https://github.com/rudderlabs/rudder-server/commit/ebc918efadb7e209790cc2973d416f416f101b53))
* do not delete staging files when opted for rudderstorge during archival ([#3801](https://github.com/rudderlabs/rudder-server/issues/3801)) ([3dff32d](https://github.com/rudderlabs/rudder-server/commit/3dff32d270a0ef5de53cdcf6a8b198390e760278))
* don't query db if archival is disabled, set parameters in jobStatus ([#3810](https://github.com/rudderlabs/rudder-server/issues/3810)) ([fdfb4f6](https://github.com/rudderlabs/rudder-server/commit/fdfb4f6547afbd4b62e2358914c7032681c9b65a))
* extend sql middleware for mssql, azure_synapse and clickhouse ([#3771](https://github.com/rudderlabs/rudder-server/issues/3771)) ([3bfc7e1](https://github.com/rudderlabs/rudder-server/commit/3bfc7e12889638aad6fc87a747303d98173aa88a))
* increased postgres cpu usage after switching to a single get jobs query ([#3812](https://github.com/rudderlabs/rudder-server/issues/3812)) ([e4a65f3](https://github.com/rudderlabs/rudder-server/commit/e4a65f38503675834175eafb78fb0836c65f49dd))
* marketo bulk upload edits ([#3778](https://github.com/rudderlabs/rudder-server/issues/3778)) ([94df125](https://github.com/rudderlabs/rudder-server/commit/94df12573175374c0795f70e860cae0ebcbd89a8))


### Miscellaneous

* add gw failure stats ([#3809](https://github.com/rudderlabs/rudder-server/issues/3809)) ([437b8d5](https://github.com/rudderlabs/rudder-server/commit/437b8d51ee0532c1c61647f1cf538acd8f4254b3))
* add support for logging duplicate messageIDs ([#3759](https://github.com/rudderlabs/rudder-server/issues/3759)) ([890ccb6](https://github.com/rudderlabs/rudder-server/commit/890ccb6224af0f4abc0bfbef639a4c671f0eaccf))
* change some worker pool logs to debug ([#3744](https://github.com/rudderlabs/rudder-server/issues/3744)) ([6c3fcca](https://github.com/rudderlabs/rudder-server/commit/6c3fcca04412895bc34f894ff6299501405524b2))
* cleanup http handlers ([#3767](https://github.com/rudderlabs/rudder-server/issues/3767)) ([5dacdcf](https://github.com/rudderlabs/rudder-server/commit/5dacdcfbad533a310f33bf47fb8abd494f1b16fe))
* cloud extract should always merge ([#3800](https://github.com/rudderlabs/rudder-server/issues/3800)) ([7d2446b](https://github.com/rudderlabs/rudder-server/commit/7d2446b921c08ef7ef044c40baaf2481c0441609))
* deltalake error message length ([#3766](https://github.com/rudderlabs/rudder-server/issues/3766)) ([3bfc7e1](https://github.com/rudderlabs/rudder-server/commit/3bfc7e12889638aad6fc87a747303d98173aa88a))
* **deps:** bump cloud.google.com/go/bigquery from 1.53.0 to 1.54.0 ([#3763](https://github.com/rudderlabs/rudder-server/issues/3763)) ([0612cc1](https://github.com/rudderlabs/rudder-server/commit/0612cc1a3466fd61ded52663019539c178dfff6e))
* **deps:** bump cloud.google.com/go/storage from 1.31.0 to 1.32.0 ([#3754](https://github.com/rudderlabs/rudder-server/issues/3754)) ([8ab2ac2](https://github.com/rudderlabs/rudder-server/commit/8ab2ac272b02b2deeb39e60a72303479e6db6628))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.319 to 1.44.323 ([#3748](https://github.com/rudderlabs/rudder-server/issues/3748)) ([7d10800](https://github.com/rudderlabs/rudder-server/commit/7d10800e9be8108fdcd2b96064a2b2e63d75de69))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.323 to 1.44.324 ([#3753](https://github.com/rudderlabs/rudder-server/issues/3753)) ([a3f28c7](https://github.com/rudderlabs/rudder-server/commit/a3f28c7a1187f045150ee675cc730583991dc76e))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.324 to 1.44.326 ([#3761](https://github.com/rudderlabs/rudder-server/issues/3761)) ([9fcead7](https://github.com/rudderlabs/rudder-server/commit/9fcead7c16394911b8f5fcfeb62edbfed8e47cad))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.326 to 1.44.327 ([#3769](https://github.com/rudderlabs/rudder-server/issues/3769)) ([930c914](https://github.com/rudderlabs/rudder-server/commit/930c91466bbbcdeedf9ba94a954343682cf598e4))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.327 to 1.44.328 ([#3774](https://github.com/rudderlabs/rudder-server/issues/3774)) ([901c69e](https://github.com/rudderlabs/rudder-server/commit/901c69e19e4a1383163a4155d01706181fc9d6fc))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.328 to 1.44.329 ([#3777](https://github.com/rudderlabs/rudder-server/issues/3777)) ([f2184ad](https://github.com/rudderlabs/rudder-server/commit/f2184adf3975d618c4ca48cefadbf05a401226f5))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.329 to 1.44.330 ([#3781](https://github.com/rudderlabs/rudder-server/issues/3781)) ([7da6d0a](https://github.com/rudderlabs/rudder-server/commit/7da6d0a08b3a34ac85e3d0a8f64bb4e0543ddb47))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.330 to 1.44.331 ([#3785](https://github.com/rudderlabs/rudder-server/issues/3785)) ([a7d7c74](https://github.com/rudderlabs/rudder-server/commit/a7d7c7474cc5bb0d16e07125a525de7c962f54cd))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.331 to 1.44.332 ([#3798](https://github.com/rudderlabs/rudder-server/issues/3798)) ([6abd76e](https://github.com/rudderlabs/rudder-server/commit/6abd76eba7be403cfdcd9cba365ae50250a0473e))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.332 to 1.45.1 ([#3818](https://github.com/rudderlabs/rudder-server/issues/3818)) ([96588bb](https://github.com/rudderlabs/rudder-server/commit/96588bb30bd9fd51ecb059dfd92feb6529d52c80))
* **deps:** bump github.com/google/uuid from 1.3.0 to 1.3.1 ([#3775](https://github.com/rudderlabs/rudder-server/issues/3775)) ([91889ad](https://github.com/rudderlabs/rudder-server/commit/91889adb790bb3de7be41cec1dd2659124875a03))
* **deps:** bump github.com/hashicorp/golang-lru/v2 from 2.0.5 to 2.0.6 ([#3789](https://github.com/rudderlabs/rudder-server/issues/3789)) ([4e5b6a7](https://github.com/rudderlabs/rudder-server/commit/4e5b6a7423695fa2d45cbfb0182392a76e78c5cc))
* **deps:** bump github.com/minio/minio-go/v7 from 7.0.61 to 7.0.62 ([#3762](https://github.com/rudderlabs/rudder-server/issues/3762)) ([417c981](https://github.com/rudderlabs/rudder-server/commit/417c981fa42fe082e47489dbd24f6b32227bd895))
* **deps:** bump github.com/minio/minio-go/v7 from 7.0.62 to 7.0.63 ([#3802](https://github.com/rudderlabs/rudder-server/issues/3802)) ([ae66f4f](https://github.com/rudderlabs/rudder-server/commit/ae66f4f795bf5987f4453bceba92226e70e503b7))
* **deps:** bump github.com/onsi/ginkgo/v2 from 2.11.0 to 2.12.0 ([#3783](https://github.com/rudderlabs/rudder-server/issues/3783)) ([0e382b4](https://github.com/rudderlabs/rudder-server/commit/0e382b4f9507ed1549c09e3ec87396953ef9b312))
* **deps:** bump github.com/rudderlabs/rudder-go-kit from 0.15.5 to 0.15.6 ([#3782](https://github.com/rudderlabs/rudder-server/issues/3782)) ([f5a7e6e](https://github.com/rudderlabs/rudder-server/commit/f5a7e6e741cc38822e6c33afcad7dc010edc5f46))
* **deps:** bump github.com/rudderlabs/sql-tunnels from 0.1.3 to 0.1.4 ([#3797](https://github.com/rudderlabs/rudder-server/issues/3797)) ([1083cfe](https://github.com/rudderlabs/rudder-server/commit/1083cfe8dabeae6422397b580bec07f467447649))
* **deps:** bump github.com/snowflakedb/gosnowflake from 1.6.23 to 1.6.24 ([#3776](https://github.com/rudderlabs/rudder-server/issues/3776)) ([ca74e38](https://github.com/rudderlabs/rudder-server/commit/ca74e3848fb48a02111220f21e97213a7291f93d))
* **deps:** bump github.com/spf13/cast from 1.5.0 to 1.5.1 ([#3770](https://github.com/rudderlabs/rudder-server/issues/3770)) ([fd30711](https://github.com/rudderlabs/rudder-server/commit/fd307118f75c7fe5b90621bca8ddc74051135295))
* **deps:** bump google.golang.org/api from 0.136.0 to 0.137.0 ([#3749](https://github.com/rudderlabs/rudder-server/issues/3749)) ([3aff568](https://github.com/rudderlabs/rudder-server/commit/3aff5687685c463c78f10f402d04684596d958fd))
* **deps:** bump google.golang.org/api from 0.137.0 to 0.138.0 ([#3760](https://github.com/rudderlabs/rudder-server/issues/3760)) ([862a0b9](https://github.com/rudderlabs/rudder-server/commit/862a0b92f67175f84f941094a9e3e9fb6a80b0a0))
* **gateway:** authentication middlewares and context information ([#3736](https://github.com/rudderlabs/rudder-server/issues/3736)) ([264c52a](https://github.com/rudderlabs/rudder-server/commit/264c52ae80d033c6e36345861d899175e18b3def))
* introduce encoding factory ([#3740](https://github.com/rudderlabs/rudder-server/issues/3740)) ([188b95c](https://github.com/rudderlabs/rudder-server/commit/188b95cd5aa199f9bd29085dabacd9ef48d87fe5))
* **jobsdb:** unify get processed and unprocessed queries ([#3742](https://github.com/rudderlabs/rudder-server/issues/3742)) ([66c7e2e](https://github.com/rudderlabs/rudder-server/commit/66c7e2efcba61ff285788c64edbb4a5405c2cd73))
* License update ([#3821](https://github.com/rudderlabs/rudder-server/issues/3821)) ([dd4dd3d](https://github.com/rudderlabs/rudder-server/commit/dd4dd3d3256d80b106f946b8e91588472e1213c9))
* option to pass *config.Config to jobsdb ([#3764](https://github.com/rudderlabs/rudder-server/issues/3764)) ([a04142e](https://github.com/rudderlabs/rudder-server/commit/a04142e65ca357c59a920d964b82c2ef7a1929ee))
* populate context with validation errors when context is nil ([#3815](https://github.com/rudderlabs/rudder-server/issues/3815)) ([dcb6a15](https://github.com/rudderlabs/rudder-server/commit/dcb6a15f1848390f1eb6cdca7f1c8a8a4f11e9fc))
* readme updates ([#3822](https://github.com/rudderlabs/rudder-server/issues/3822)) ([4c258a3](https://github.com/rudderlabs/rudder-server/commit/4c258a32d18756f5941ca9221a43c13163b9396c))
* remove archival for jobsdb journal tables ([#3758](https://github.com/rudderlabs/rudder-server/issues/3758)) ([ff80a1d](https://github.com/rudderlabs/rudder-server/commit/ff80a1d3bcfdce7cdb9508b936d6a07892e0e9f9))
* remove Init and exported struct variables from Archiver ([#3735](https://github.com/rudderlabs/rudder-server/issues/3735)) ([6c3fcca](https://github.com/rudderlabs/rudder-server/commit/6c3fcca04412895bc34f894ff6299501405524b2))
* replay internal endpoint ([#3746](https://github.com/rudderlabs/rudder-server/issues/3746)) ([cd7557f](https://github.com/rudderlabs/rudder-server/commit/cd7557f3e5f1001734a602754a136926fec29bb4))
* revert warehouse tests race detection ([#3825](https://github.com/rudderlabs/rudder-server/issues/3825)) ([d08198e](https://github.com/rudderlabs/rudder-server/commit/d08198e69a46cce09fa55b7f37d0cd2ed0ad4e27))
* router_response_counts stat now shows if it's a retry attempt ([#3799](https://github.com/rudderlabs/rudder-server/issues/3799)) ([ec07777](https://github.com/rudderlabs/rudder-server/commit/ec077773e15d2b97e43af7b7859a4f0849ac748f))
* **router:** provide more debug info when detecting an illegal job sequence ([#3787](https://github.com/rudderlabs/rudder-server/issues/3787)) ([9f1c5fb](https://github.com/rudderlabs/rudder-server/commit/9f1c5fb0b1bde26c4d7e242006794fbe096c8757))
* slave cleanup and introduce tests ([#3728](https://github.com/rudderlabs/rudder-server/issues/3728)) ([6c3fcca](https://github.com/rudderlabs/rudder-server/commit/6c3fcca04412895bc34f894ff6299501405524b2))
* update license to ELv2 ([#3823](https://github.com/rudderlabs/rudder-server/issues/3823)) ([4648ea3](https://github.com/rudderlabs/rudder-server/commit/4648ea315962a925bd017d43c5e4a779dd6a87ab))
* uploads cleanup ([#3743](https://github.com/rudderlabs/rudder-server/issues/3743)) ([ca52403](https://github.com/rudderlabs/rudder-server/commit/ca52403c0fd952d6256e2a6cf624ae11a3a05ebb))
* warehouse tests race detection ([#3773](https://github.com/rudderlabs/rudder-server/issues/3773)) ([ce2ed33](https://github.com/rudderlabs/rudder-server/commit/ce2ed332a45b3deafc7284e2629fb21a3f756aed))

## [1.12.2](https://github.com/rudderlabs/rudder-server/compare/v1.12.1...v1.12.2) (2023-08-22)


### Bug Fixes

* extend sql middleware for mssql, azure_synapse and clickhouse ([#3771](https://github.com/rudderlabs/rudder-server/issues/3771)) ([e8809bb](https://github.com/rudderlabs/rudder-server/commit/e8809bbbf123940548a3112529a7dbc0ca0125d7))


### Miscellaneous

* deltalake error message length ([#3766](https://github.com/rudderlabs/rudder-server/issues/3766)) ([fa09173](https://github.com/rudderlabs/rudder-server/commit/fa091738b2460c58fc8e575d381e74093ee46ba6))

## [1.12.1](https://github.com/rudderlabs/rudder-server/compare/v1.12.0...v1.12.1) (2023-08-16)


### Miscellaneous

* bingads safetypecast ([#3750](https://github.com/rudderlabs/rudder-server/issues/3750)) ([6204c3e](https://github.com/rudderlabs/rudder-server/commit/6204c3e3e8796a38e9c21906bcc088a1dd2e454f))

## [1.12.0](https://github.com/rudderlabs/rudder-server/compare/v1.11.2...v1.12.0) (2023-08-14)


### Features

* bing ads bulk upload ([#3371](https://github.com/rudderlabs/rudder-server/issues/3371)) ([574d0a5](https://github.com/rudderlabs/rudder-server/commit/574d0a52de66e71bc5756e435a5d1e9c9014ac28))
* parse replay configuration from backend config ([#3703](https://github.com/rudderlabs/rudder-server/issues/3703)) ([35f55e0](https://github.com/rudderlabs/rudder-server/commit/35f55e0537bd664756330906c19f07c16206a762))


### Bug Fixes

* add index on reported_at column of reports table ([#3606](https://github.com/rudderlabs/rudder-server/issues/3606)) ([4171517](https://github.com/rudderlabs/rudder-server/commit/4171517b8c896e033eb2267e631560a11e353ad4))
* cleanup for warehouse integration tests ([#3596](https://github.com/rudderlabs/rudder-server/issues/3596)) ([4171517](https://github.com/rudderlabs/rudder-server/commit/4171517b8c896e033eb2267e631560a11e353ad4))
* ignore workspace if no backup config is found ([#3685](https://github.com/rudderlabs/rudder-server/issues/3685)) ([dd3f42e](https://github.com/rudderlabs/rudder-server/commit/dd3f42e347813727e6a3f164d2a50bdfe0ca5595))
* illegal job sequence during barrier enter in router pickup ([#3737](https://github.com/rudderlabs/rudder-server/issues/3737)) ([5017146](https://github.com/rudderlabs/rudder-server/commit/5017146b3dd3f0bacd20db8e5e96c869ccb55b03))
* **jobsdb:** when running in embedded mode migration fails with column workspace_id does not exist ([#3714](https://github.com/rudderlabs/rudder-server/issues/3714)) ([817e97f](https://github.com/rudderlabs/rudder-server/commit/817e97ff18c3fe4b5eef06debaeaaab816b200ec))
* minio manager race ([#3672](https://github.com/rudderlabs/rudder-server/issues/3672)) ([54e3055](https://github.com/rudderlabs/rudder-server/commit/54e305591d0d64fb39a4499f3a1d9ddd3e603d16))
* redshift dedup pick latest entry ([#3603](https://github.com/rudderlabs/rudder-server/issues/3603)) ([4171517](https://github.com/rudderlabs/rudder-server/commit/4171517b8c896e033eb2267e631560a11e353ad4))
* send last error response for aborted jobs to reporting ([#3692](https://github.com/rudderlabs/rudder-server/issues/3692)) ([cfbeee9](https://github.com/rudderlabs/rudder-server/commit/cfbeee972c9fa7a78890c01b69fd585f0894d212))
* user transformations timeout ([#3583](https://github.com/rudderlabs/rudder-server/issues/3583)) ([4171517](https://github.com/rudderlabs/rudder-server/commit/4171517b8c896e033eb2267e631560a11e353ad4))
* warehouse stringmap configs are lower case w.r.t viper ([#3592](https://github.com/rudderlabs/rudder-server/issues/3592)) ([4171517](https://github.com/rudderlabs/rudder-server/commit/4171517b8c896e033eb2267e631560a11e353ad4))


### Miscellaneous

* add custom buckets to gateway.user_suppression_age ([#3679](https://github.com/rudderlabs/rudder-server/issues/3679)) ([bef1280](https://github.com/rudderlabs/rudder-server/commit/bef12808b5b32905157becd619cc9c83d40d5032))
* add max connections to warehouse and pgnotifier ([#3597](https://github.com/rudderlabs/rudder-server/issues/3597)) ([4171517](https://github.com/rudderlabs/rudder-server/commit/4171517b8c896e033eb2267e631560a11e353ad4))
* add provision to disable tracking event names from a source for reporting ([#3632](https://github.com/rudderlabs/rudder-server/issues/3632)) ([4171517](https://github.com/rudderlabs/rudder-server/commit/4171517b8c896e033eb2267e631560a11e353ad4))
* added trino and spark test ([#3525](https://github.com/rudderlabs/rudder-server/issues/3525)) ([4171517](https://github.com/rudderlabs/rudder-server/commit/4171517b8c896e033eb2267e631560a11e353ad4))
* addressing review coments from [#3602](https://github.com/rudderlabs/rudder-server/issues/3602) ([#3713](https://github.com/rudderlabs/rudder-server/issues/3713)) ([141d109](https://github.com/rudderlabs/rudder-server/commit/141d109a5b4e8f4eda51c20b2c3a867ba9348c7f))
* archiver cleanup ([#3726](https://github.com/rudderlabs/rudder-server/issues/3726)) ([e9b6a69](https://github.com/rudderlabs/rudder-server/commit/e9b6a69bc4513d7917c841a6c93b0401ab10be94))
* cleanup integrations package ([#3635](https://github.com/rudderlabs/rudder-server/issues/3635)) ([4171517](https://github.com/rudderlabs/rudder-server/commit/4171517b8c896e033eb2267e631560a11e353ad4))
* **deps:** bump cloud.google.com/go/bigquery from 1.52.0 to 1.53.0 ([#3671](https://github.com/rudderlabs/rudder-server/issues/3671)) ([8be90cb](https://github.com/rudderlabs/rudder-server/commit/8be90cb062be687044d73eae562309fc3a4fe77d))
* **deps:** bump cloud.google.com/go/pubsub from 1.32.0 to 1.33.0 ([#3668](https://github.com/rudderlabs/rudder-server/issues/3668)) ([c35d127](https://github.com/rudderlabs/rudder-server/commit/c35d127f5c071c2f95537d81a52c0dd15c3540a9))
* **deps:** bump cloud.google.com/go/storage from 1.30.1 to 1.31.0 ([#3625](https://github.com/rudderlabs/rudder-server/issues/3625)) ([4171517](https://github.com/rudderlabs/rudder-server/commit/4171517b8c896e033eb2267e631560a11e353ad4))
* **deps:** bump github.com/apache/pulsar-client-go from 0.10.0 to 0.11.0 ([#3622](https://github.com/rudderlabs/rudder-server/issues/3622)) ([4171517](https://github.com/rudderlabs/rudder-server/commit/4171517b8c896e033eb2267e631560a11e353ad4))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.295 to 1.44.299 ([#3615](https://github.com/rudderlabs/rudder-server/issues/3615)) ([4171517](https://github.com/rudderlabs/rudder-server/commit/4171517b8c896e033eb2267e631560a11e353ad4))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.299 to 1.44.300 ([#3636](https://github.com/rudderlabs/rudder-server/issues/3636)) ([4171517](https://github.com/rudderlabs/rudder-server/commit/4171517b8c896e033eb2267e631560a11e353ad4))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.300 to 1.44.301 ([#3640](https://github.com/rudderlabs/rudder-server/issues/3640)) ([4171517](https://github.com/rudderlabs/rudder-server/commit/4171517b8c896e033eb2267e631560a11e353ad4))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.301 to 1.44.302 ([#3646](https://github.com/rudderlabs/rudder-server/issues/3646)) ([4171517](https://github.com/rudderlabs/rudder-server/commit/4171517b8c896e033eb2267e631560a11e353ad4))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.301 to 1.44.302 ([#3646](https://github.com/rudderlabs/rudder-server/issues/3646)) ([b05d2d6](https://github.com/rudderlabs/rudder-server/commit/b05d2d64f7cc733b4d4af77d5ea33a018216d03d))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.302 to 1.44.304 ([#3650](https://github.com/rudderlabs/rudder-server/issues/3650)) ([4171517](https://github.com/rudderlabs/rudder-server/commit/4171517b8c896e033eb2267e631560a11e353ad4))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.302 to 1.44.304 ([#3650](https://github.com/rudderlabs/rudder-server/issues/3650)) ([edc9396](https://github.com/rudderlabs/rudder-server/commit/edc9396dd8ca65ae7b0ae1a7ac273e4e5dfe716b))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.304 to 1.44.305 ([#3654](https://github.com/rudderlabs/rudder-server/issues/3654)) ([4171517](https://github.com/rudderlabs/rudder-server/commit/4171517b8c896e033eb2267e631560a11e353ad4))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.304 to 1.44.305 ([#3654](https://github.com/rudderlabs/rudder-server/issues/3654)) ([366393e](https://github.com/rudderlabs/rudder-server/commit/366393e5bb42ae3437d88fa652ca31356748c590))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.305 to 1.44.306 ([#3663](https://github.com/rudderlabs/rudder-server/issues/3663)) ([f3cd10c](https://github.com/rudderlabs/rudder-server/commit/f3cd10cfc18c41704a04667df7c92a1b272d01ec))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.306 to 1.44.307 ([#3669](https://github.com/rudderlabs/rudder-server/issues/3669)) ([e179725](https://github.com/rudderlabs/rudder-server/commit/e179725f40c867e049b43c971cfd772f29036d29))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.307 to 1.44.312 ([#3686](https://github.com/rudderlabs/rudder-server/issues/3686)) ([a4edf6c](https://github.com/rudderlabs/rudder-server/commit/a4edf6ce548bf4308d44527c73ecd644577eb5fd))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.312 to 1.44.314 ([#3693](https://github.com/rudderlabs/rudder-server/issues/3693)) ([2bc503d](https://github.com/rudderlabs/rudder-server/commit/2bc503d0d0fc24afc9689d558411887adf5f5064))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.314 to 1.44.315 ([#3699](https://github.com/rudderlabs/rudder-server/issues/3699)) ([2467eab](https://github.com/rudderlabs/rudder-server/commit/2467eab3ace3410827a53785a0bdd34a503de37a))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.315 to 1.44.317 ([#3712](https://github.com/rudderlabs/rudder-server/issues/3712)) ([de33fc3](https://github.com/rudderlabs/rudder-server/commit/de33fc3dfc8fc7b79b5d4911442689e87985eba6))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.317 to 1.44.318 ([#3718](https://github.com/rudderlabs/rudder-server/issues/3718)) ([7719719](https://github.com/rudderlabs/rudder-server/commit/7719719125002d80f57fe2f1a2cafce6df97402e))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.318 to 1.44.319 ([#3722](https://github.com/rudderlabs/rudder-server/issues/3722)) ([06477fc](https://github.com/rudderlabs/rudder-server/commit/06477fcd508b10971be976faf4d44b2db30cfdcc))
* **deps:** bump github.com/confluentinc/confluent-kafka-go/v2 from 2.1.1 to 2.2.0 ([#3628](https://github.com/rudderlabs/rudder-server/issues/3628)) ([4171517](https://github.com/rudderlabs/rudder-server/commit/4171517b8c896e033eb2267e631560a11e353ad4))
* **deps:** bump github.com/databricks/databricks-sql-go from 1.3.1 to 1.4.0 ([#3734](https://github.com/rudderlabs/rudder-server/issues/3734)) ([c948122](https://github.com/rudderlabs/rudder-server/commit/c9481229b3b6fbf6dec6954c3367cadd1ea94dbb))
* **deps:** bump github.com/dgraph-io/badger/v4 from 4.1.0 to 4.2.0 ([#3711](https://github.com/rudderlabs/rudder-server/issues/3711)) ([6a1c49b](https://github.com/rudderlabs/rudder-server/commit/6a1c49bc9f6346cd9677ed265658bf1db462f914))
* **deps:** bump github.com/go-chi/chi/v5 from 5.0.8 to 5.0.10 ([#3637](https://github.com/rudderlabs/rudder-server/issues/3637)) ([4171517](https://github.com/rudderlabs/rudder-server/commit/4171517b8c896e033eb2267e631560a11e353ad4))
* **deps:** bump github.com/hashicorp/golang-lru/v2 from 2.0.4 to 2.0.5 ([#3725](https://github.com/rudderlabs/rudder-server/issues/3725)) ([5a36137](https://github.com/rudderlabs/rudder-server/commit/5a3613763b289b3dff17173579e4b35bf88c9a8b))
* **deps:** bump github.com/iancoleman/strcase from 0.2.0 to 0.3.0 ([#3626](https://github.com/rudderlabs/rudder-server/issues/3626)) ([4171517](https://github.com/rudderlabs/rudder-server/commit/4171517b8c896e033eb2267e631560a11e353ad4))
* **deps:** bump github.com/minio/minio-go/v7 from 7.0.59 to 7.0.60 ([#3621](https://github.com/rudderlabs/rudder-server/issues/3621)) ([4171517](https://github.com/rudderlabs/rudder-server/commit/4171517b8c896e033eb2267e631560a11e353ad4))
* **deps:** bump github.com/minio/minio-go/v7 from 7.0.60 to 7.0.61 ([#3639](https://github.com/rudderlabs/rudder-server/issues/3639)) ([4171517](https://github.com/rudderlabs/rudder-server/commit/4171517b8c896e033eb2267e631560a11e353ad4))
* **deps:** bump github.com/onsi/gomega from 1.27.8 to 1.27.9 ([#3664](https://github.com/rudderlabs/rudder-server/issues/3664)) ([197ee3f](https://github.com/rudderlabs/rudder-server/commit/197ee3f0ff493944e305ce1c39237be301405780))
* **deps:** bump github.com/onsi/gomega from 1.27.9 to 1.27.10 ([#3667](https://github.com/rudderlabs/rudder-server/issues/3667)) ([1c3cd4f](https://github.com/rudderlabs/rudder-server/commit/1c3cd4f4534e9ca6f4c4695722b96af4d48047a2))
* **deps:** bump github.com/rudderlabs/rudder-go-kit from 0.15.4 to 0.15.5 ([#3724](https://github.com/rudderlabs/rudder-server/issues/3724)) ([b199d1d](https://github.com/rudderlabs/rudder-server/commit/b199d1dcaffec04159dbcb0248b9e3bed9c6228f))
* **deps:** bump github.com/segmentio/kafka-go from 0.4.40 to 0.4.42 ([#3620](https://github.com/rudderlabs/rudder-server/issues/3620)) ([4171517](https://github.com/rudderlabs/rudder-server/commit/4171517b8c896e033eb2267e631560a11e353ad4))
* **deps:** bump github.com/snowflakedb/gosnowflake from 1.6.22 to 1.6.23 ([#3673](https://github.com/rudderlabs/rudder-server/issues/3673)) ([a22ea8c](https://github.com/rudderlabs/rudder-server/commit/a22ea8c2785f953b3e7372fd38e8152836b3d630))
* **deps:** bump github.com/tidwall/gjson from 1.14.4 to 1.15.0 ([#3681](https://github.com/rudderlabs/rudder-server/issues/3681)) ([b25173e](https://github.com/rudderlabs/rudder-server/commit/b25173e601386fa0b433b0e169f4ba5813102673))
* **deps:** bump github.com/tidwall/gjson from 1.15.0 to 1.16.0 ([#3732](https://github.com/rudderlabs/rudder-server/issues/3732)) ([48f1717](https://github.com/rudderlabs/rudder-server/commit/48f171702f2bb07cda818f40bb6e64ca03671b06))
* **deps:** bump go.uber.org/atomic from 1.10.0 to 1.11.0 ([#3587](https://github.com/rudderlabs/rudder-server/issues/3587)) ([4171517](https://github.com/rudderlabs/rudder-server/commit/4171517b8c896e033eb2267e631560a11e353ad4))
* **deps:** bump go.uber.org/automaxprocs from 1.5.2 to 1.5.3 ([#3651](https://github.com/rudderlabs/rudder-server/issues/3651)) ([4171517](https://github.com/rudderlabs/rudder-server/commit/4171517b8c896e033eb2267e631560a11e353ad4))
* **deps:** bump go.uber.org/automaxprocs from 1.5.2 to 1.5.3 ([#3651](https://github.com/rudderlabs/rudder-server/issues/3651)) ([f9a19f3](https://github.com/rudderlabs/rudder-server/commit/f9a19f31558eed57dcd031f7c675f0ead52a1c98))
* **deps:** bump golang.org/x/oauth2 from 0.10.0 to 0.11.0 ([#3710](https://github.com/rudderlabs/rudder-server/issues/3710)) ([92e1bf2](https://github.com/rudderlabs/rudder-server/commit/92e1bf25f7a4fc385eb3f9eed88b67701502c5c7))
* **deps:** bump golang.org/x/oauth2 from 0.9.0 to 0.10.0 ([#3585](https://github.com/rudderlabs/rudder-server/issues/3585)) ([4171517](https://github.com/rudderlabs/rudder-server/commit/4171517b8c896e033eb2267e631560a11e353ad4))
* **deps:** bump google.golang.org/api from 0.129.0 to 0.130.0 ([#3588](https://github.com/rudderlabs/rudder-server/issues/3588)) ([4171517](https://github.com/rudderlabs/rudder-server/commit/4171517b8c896e033eb2267e631560a11e353ad4))
* **deps:** bump google.golang.org/api from 0.130.0 to 0.131.0 ([#3627](https://github.com/rudderlabs/rudder-server/issues/3627)) ([4171517](https://github.com/rudderlabs/rudder-server/commit/4171517b8c896e033eb2267e631560a11e353ad4))
* **deps:** bump google.golang.org/api from 0.131.0 to 0.132.0 ([#3647](https://github.com/rudderlabs/rudder-server/issues/3647)) ([4171517](https://github.com/rudderlabs/rudder-server/commit/4171517b8c896e033eb2267e631560a11e353ad4))
* **deps:** bump google.golang.org/api from 0.131.0 to 0.132.0 ([#3647](https://github.com/rudderlabs/rudder-server/issues/3647)) ([ffb993e](https://github.com/rudderlabs/rudder-server/commit/ffb993e79e4de6aafe4ddc0a4c597545e0f856ad))
* **deps:** bump google.golang.org/api from 0.132.0 to 0.133.0 ([#3670](https://github.com/rudderlabs/rudder-server/issues/3670)) ([5c3a0d0](https://github.com/rudderlabs/rudder-server/commit/5c3a0d035278ad10314400f14970949f70af3730))
* **deps:** bump google.golang.org/api from 0.133.0 to 0.134.0 ([#3677](https://github.com/rudderlabs/rudder-server/issues/3677)) ([06b1e7b](https://github.com/rudderlabs/rudder-server/commit/06b1e7b8fd33078b7406dcd0e86b43d65d101241))
* **deps:** bump google.golang.org/api from 0.134.0 to 0.135.0 ([#3717](https://github.com/rudderlabs/rudder-server/issues/3717)) ([bd329f8](https://github.com/rudderlabs/rudder-server/commit/bd329f868628ba218ea09452628609797faaa9ea))
* **deps:** bump google.golang.org/api from 0.135.0 to 0.136.0 ([#3723](https://github.com/rudderlabs/rudder-server/issues/3723)) ([e045ef3](https://github.com/rudderlabs/rudder-server/commit/e045ef38b7d38d5ee9af1590a4fcc72d1a759418))
* **deps:** bump google.golang.org/grpc from 1.56.1 to 1.56.2 ([#3599](https://github.com/rudderlabs/rudder-server/issues/3599)) ([4171517](https://github.com/rudderlabs/rudder-server/commit/4171517b8c896e033eb2267e631560a11e353ad4))
* **deps:** bump google.golang.org/grpc from 1.56.2 to 1.57.0 ([#3675](https://github.com/rudderlabs/rudder-server/issues/3675)) ([277767b](https://github.com/rudderlabs/rudder-server/commit/277767b1bb91cf2d9fab8d323f577a44b60df33b))
* drop failing backups after few retries ([#3695](https://github.com/rudderlabs/rudder-server/issues/3695)) ([c81c66f](https://github.com/rudderlabs/rudder-server/commit/c81c66f724c6fa360ea06fe349ce60200f11e6f1))
* gateway ([#3708](https://github.com/rudderlabs/rudder-server/issues/3708)) ([3cc17f3](https://github.com/rudderlabs/rudder-server/commit/3cc17f390d038d6c3f57ce2ec6a329fa1505c196))
* gateway backend config initialisation improvements ([#3688](https://github.com/rudderlabs/rudder-server/issues/3688)) ([3cca234](https://github.com/rudderlabs/rudder-server/commit/3cca234a9c9141aec4fef77fa156095e027c652c))
* increase transformer request timeouts ([#3701](https://github.com/rudderlabs/rudder-server/issues/3701)) ([998ce44](https://github.com/rudderlabs/rudder-server/commit/998ce44b37ab77729c774fcc6ece87118dea6c5d))
* introduce source category for deduplication ([#3730](https://github.com/rudderlabs/rudder-server/issues/3730)) ([00f994b](https://github.com/rudderlabs/rudder-server/commit/00f994b6a47399ba6ec4a0196de481b82577c56d))
* **jobsdb:** increase maintenance operation timeouts and make them hot-reloadable ([#3601](https://github.com/rudderlabs/rudder-server/issues/3601)) ([1c94c53](https://github.com/rudderlabs/rudder-server/commit/1c94c53975c29caef0492f016634aac52ff02919))
* move warehouse handle to router ([#3687](https://github.com/rudderlabs/rudder-server/issues/3687)) ([e227046](https://github.com/rudderlabs/rudder-server/commit/e227046b1dfae9d88e98a51da7db77b7d7b7a662))
* remove google cloud storage dependency for gcs datalake test using fake-gcs-server ([#3576](https://github.com/rudderlabs/rudder-server/issues/3576)) ([4171517](https://github.com/rudderlabs/rudder-server/commit/4171517b8c896e033eb2267e631560a11e353ad4))
* remove notion artefacts ([#3694](https://github.com/rudderlabs/rudder-server/issues/3694)) ([fbd99c7](https://github.com/rudderlabs/rudder-server/commit/fbd99c75528c69758fc3b2d5de64b0a80b508a1e))
* remove unused ginkgo suites ([#3662](https://github.com/rudderlabs/rudder-server/issues/3662)) ([66a863a](https://github.com/rudderlabs/rudder-server/commit/66a863acc9e94329e18e5a4da1dbf4371f76bdc2))
* standardize warehouse timeout config name ([#3553](https://github.com/rudderlabs/rudder-server/issues/3553)) ([1cdc6d1](https://github.com/rudderlabs/rudder-server/commit/1cdc6d12d8311c62bf41c3e5b4246ac87eb39844))
* warehouse backend config refactoring ([#3602](https://github.com/rudderlabs/rudder-server/issues/3602)) ([e48c98e](https://github.com/rudderlabs/rudder-server/commit/e48c98ea939150be4ea46e214d4703a183eed6fa))
* warehouse sql stats ([#3638](https://github.com/rudderlabs/rudder-server/issues/3638)) ([4171517](https://github.com/rudderlabs/rudder-server/commit/4171517b8c896e033eb2267e631560a11e353ad4))
* warehouse sql stats ([#3638](https://github.com/rudderlabs/rudder-server/issues/3638)) ([e20976d](https://github.com/rudderlabs/rudder-server/commit/e20976df8243a60ca64b02ea10f436986ef6064e))

## [1.11.4](https://github.com/rudderlabs/rudder-server/compare/v1.11.3...v1.11.4) (2023-08-08)


### Bug Fixes

* **jobsdb:** when running in embedded mode migration fails with column workspace_id does not exist ([#3714](https://github.com/rudderlabs/rudder-server/issues/3714)) ([744cfd6](https://github.com/rudderlabs/rudder-server/commit/744cfd6f7dc6f3ebf1d28a71fd2582b5b0ca1355))

## [1.11.3](https://github.com/rudderlabs/rudder-server/compare/v1.11.2...v1.11.3) (2023-07-28)


### Miscellaneous

* add custom buckets to gateway.user_suppression_age ([#3679](https://github.com/rudderlabs/rudder-server/issues/3679)) ([d1bc95c](https://github.com/rudderlabs/rudder-server/commit/d1bc95c519832e392ea5d87ee13261264c4c7ebf))

## [1.11.2](https://github.com/rudderlabs/rudder-server/compare/v1.11.1...v1.11.2) (2023-07-19)


### Miscellaneous

* fix stat table prefix ([#3644](https://github.com/rudderlabs/rudder-server/issues/3644)) ([204a577](https://github.com/rudderlabs/rudder-server/commit/204a577b343ac4bd95a5dd462893e759495ee482))

## [1.11.1](https://github.com/rudderlabs/rudder-server/compare/v1.11.0...v1.11.1) (2023-07-19)


### Bug Fixes

* **destination:** fix: add max-open connections & close deleted rows for reporting modules ([#3643](https://github.com/rudderlabs/rudder-server/issues/3643)) ([8e5a8c5](https://github.com/rudderlabs/rudder-server/commit/8e5a8c525b7d832d434117c8fbb6637727a90f06))


### Miscellaneous

* fix negative pending event count ([#3641](https://github.com/rudderlabs/rudder-server/issues/3641)) ([74d98fd](https://github.com/rudderlabs/rudder-server/commit/74d98fd6a1eccceb7f5ddcec095a311565d2f76b))

## [1.11.0](https://github.com/rudderlabs/rudder-server/compare/v1.10.0...v1.11.0) (2023-07-13)


### Features

* save webhook (/source transformation) failures to proc errors ([#3522](https://github.com/rudderlabs/rudder-server/issues/3522)) ([45a1802](https://github.com/rudderlabs/rudder-server/commit/45a18028c094906377928d8b58de74b4c741609f))
* send stats for the time taken for suppression ([#3542](https://github.com/rudderlabs/rudder-server/issues/3542)) ([45955e2](https://github.com/rudderlabs/rudder-server/commit/45955e2461881e5a1169af1fdc69a06a4e5de499))


### Bug Fixes

* jobsdb panics during recovery after backup failure(s) ([#3580](https://github.com/rudderlabs/rudder-server/issues/3580)) ([abd9c8c](https://github.com/rudderlabs/rudder-server/commit/abd9c8c4a3507cdf52051b8a10108a70cc271a3a))
* transformation does not retry indefinitely when control plane is down ([#3581](https://github.com/rudderlabs/rudder-server/issues/3581)) ([1c6fc24](https://github.com/rudderlabs/rudder-server/commit/1c6fc244a23616aa9d0b3c91937434186ad87a5c))


### Miscellaneous

* **deps:** bump cloud.google.com/go/bigquery from 1.51.2 to 1.52.0 ([#3556](https://github.com/rudderlabs/rudder-server/issues/3556)) ([2936c04](https://github.com/rudderlabs/rudder-server/commit/2936c048c2bb29207b6236678d90db8d9c2c91b4))
* **deps:** bump cloud.google.com/go/pubsub from 1.31.0 to 1.32.0 ([#3563](https://github.com/rudderlabs/rudder-server/issues/3563)) ([496aca7](https://github.com/rudderlabs/rudder-server/commit/496aca763cee6a37ca7f64bc03646b65c5c881a6))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.282 to 1.44.283 ([#3509](https://github.com/rudderlabs/rudder-server/issues/3509)) ([a69c422](https://github.com/rudderlabs/rudder-server/commit/a69c4223f733198ba0ca70795a8d1296465a8f0f))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.283 to 1.44.284 ([#3515](https://github.com/rudderlabs/rudder-server/issues/3515)) ([a69c422](https://github.com/rudderlabs/rudder-server/commit/a69c4223f733198ba0ca70795a8d1296465a8f0f))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.284 to 1.44.285 ([#3520](https://github.com/rudderlabs/rudder-server/issues/3520)) ([a69c422](https://github.com/rudderlabs/rudder-server/commit/a69c4223f733198ba0ca70795a8d1296465a8f0f))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.285 to 1.44.287 ([#3536](https://github.com/rudderlabs/rudder-server/issues/3536)) ([a69c422](https://github.com/rudderlabs/rudder-server/commit/a69c4223f733198ba0ca70795a8d1296465a8f0f))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.287 to 1.44.288 ([#3545](https://github.com/rudderlabs/rudder-server/issues/3545)) ([486a7e5](https://github.com/rudderlabs/rudder-server/commit/486a7e5a52d496997c0880440192048f16884ab5))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.288 to 1.44.289 ([#3550](https://github.com/rudderlabs/rudder-server/issues/3550)) ([4d1e3e6](https://github.com/rudderlabs/rudder-server/commit/4d1e3e6accf8ac9e3c239438fb60ef7a7ddf716c))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.289 to 1.44.290 ([#3555](https://github.com/rudderlabs/rudder-server/issues/3555)) ([0dbb328](https://github.com/rudderlabs/rudder-server/commit/0dbb328d186ef2f7d52a5af8010b491d5bc1379a))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.290 to 1.44.294 ([#3575](https://github.com/rudderlabs/rudder-server/issues/3575)) ([6cb7bf1](https://github.com/rudderlabs/rudder-server/commit/6cb7bf1ce609b8c291696648bac09b3ad33de95d))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.294 to 1.44.295 ([#3579](https://github.com/rudderlabs/rudder-server/issues/3579)) ([5c442c0](https://github.com/rudderlabs/rudder-server/commit/5c442c0ec0c6c1ad4701b1b9b5259294c492dfef))
* **deps:** bump github.com/databricks/databricks-sql-go from 1.3.0 to 1.3.1 ([#3558](https://github.com/rudderlabs/rudder-server/issues/3558)) ([4e661dd](https://github.com/rudderlabs/rudder-server/commit/4e661ddd39273b7aea13a272b6b07158f282ec1a))
* **deps:** bump github.com/hashicorp/golang-lru/v2 from 2.0.3 to 2.0.4 ([#3538](https://github.com/rudderlabs/rudder-server/issues/3538)) ([a69c422](https://github.com/rudderlabs/rudder-server/commit/a69c4223f733198ba0ca70795a8d1296465a8f0f))
* **deps:** bump github.com/minio/minio-go/v7 from 7.0.56 to 7.0.57 ([#3511](https://github.com/rudderlabs/rudder-server/issues/3511)) ([a69c422](https://github.com/rudderlabs/rudder-server/commit/a69c4223f733198ba0ca70795a8d1296465a8f0f))
* **deps:** bump github.com/minio/minio-go/v7 from 7.0.57 to 7.0.58 ([#3546](https://github.com/rudderlabs/rudder-server/issues/3546)) ([9b15bb9](https://github.com/rudderlabs/rudder-server/commit/9b15bb96f15f9058d73347e274bc329ac6e84f2b))
* **deps:** bump github.com/minio/minio-go/v7 from 7.0.58 to 7.0.59 ([#3569](https://github.com/rudderlabs/rudder-server/issues/3569)) ([3bdd305](https://github.com/rudderlabs/rudder-server/commit/3bdd305a07332a202e9f1edee1fc0f46ef4b8dd5))
* **deps:** bump github.com/onsi/ginkgo/v2 from 2.10.0 to 2.11.0 ([#3516](https://github.com/rudderlabs/rudder-server/issues/3516)) ([a69c422](https://github.com/rudderlabs/rudder-server/commit/a69c4223f733198ba0ca70795a8d1296465a8f0f))
* **deps:** bump github.com/rudderlabs/compose-test from 0.1.1 to 0.1.2 ([#3547](https://github.com/rudderlabs/rudder-server/issues/3547)) ([55bde71](https://github.com/rudderlabs/rudder-server/commit/55bde716dfddd17a572c875ea5d656b0a49f1184))
* **deps:** bump github.com/rudderlabs/rudder-go-kit from 0.15.0 to 0.15.1 ([#3530](https://github.com/rudderlabs/rudder-server/issues/3530)) ([a69c422](https://github.com/rudderlabs/rudder-server/commit/a69c4223f733198ba0ca70795a8d1296465a8f0f))
* **deps:** bump github.com/urfave/cli/v2 from 2.25.6 to 2.25.7 ([#3514](https://github.com/rudderlabs/rudder-server/issues/3514)) ([a69c422](https://github.com/rudderlabs/rudder-server/commit/a69c4223f733198ba0ca70795a8d1296465a8f0f))
* **deps:** bump google.golang.org/api from 0.127.0 to 0.128.0 ([#3508](https://github.com/rudderlabs/rudder-server/issues/3508)) ([a69c422](https://github.com/rudderlabs/rudder-server/commit/a69c4223f733198ba0ca70795a8d1296465a8f0f))
* **deps:** bump google.golang.org/api from 0.128.0 to 0.129.0 ([#3564](https://github.com/rudderlabs/rudder-server/issues/3564)) ([6cda94d](https://github.com/rudderlabs/rudder-server/commit/6cda94d45a38b60e416f39a0b40ed19caa7b5d24))
* **deps:** bump google.golang.org/grpc from 1.55.0 to 1.56.0 ([#3510](https://github.com/rudderlabs/rudder-server/issues/3510)) ([a69c422](https://github.com/rudderlabs/rudder-server/commit/a69c4223f733198ba0ca70795a8d1296465a8f0f))
* **deps:** bump google.golang.org/grpc from 1.56.0 to 1.56.1 ([#3537](https://github.com/rudderlabs/rudder-server/issues/3537)) ([a69c422](https://github.com/rudderlabs/rudder-server/commit/a69c4223f733198ba0ca70795a8d1296465a8f0f))
* **deps:** bump google.golang.org/protobuf from 1.30.0 to 1.31.0 ([#3557](https://github.com/rudderlabs/rudder-server/issues/3557)) ([6f42c97](https://github.com/rudderlabs/rudder-server/commit/6f42c976d7fcec660cf077a61f4eee8c29579b5a))
* drop attempt_number tag from metrics ([#3551](https://github.com/rudderlabs/rudder-server/issues/3551)) ([af3fec1](https://github.com/rudderlabs/rudder-server/commit/af3fec183909a8e9be6e20d4c8501376619157a0))
* drop multitenant ([573d6ff](https://github.com/rudderlabs/rudder-server/commit/573d6ff43124603ea0d32412c893467e850ee8e6))
* drop union query, fair pickup and multitenant handle ([#3521](https://github.com/rudderlabs/rudder-server/issues/3521)) ([573d6ff](https://github.com/rudderlabs/rudder-server/commit/573d6ff43124603ea0d32412c893467e850ee8e6))
* exclude attempt from metrics ([#3549](https://github.com/rudderlabs/rudder-server/issues/3549)) ([75d08dc](https://github.com/rudderlabs/rudder-server/commit/75d08dc7d5d8ee2401d43160c252bb31804d8307))
* gateway_response_time buckets ([#3554](https://github.com/rudderlabs/rudder-server/issues/3554)) ([bed100d](https://github.com/rudderlabs/rudder-server/commit/bed100da4db87fa6f01c78b921120d12daf8b289))
* **gateway:** move warehouse fetch tables under internal ([#3540](https://github.com/rudderlabs/rudder-server/issues/3540)) ([a69c422](https://github.com/rudderlabs/rudder-server/commit/a69c4223f733198ba0ca70795a8d1296465a8f0f))
* increase golangci lint execution timeout ([#3539](https://github.com/rudderlabs/rudder-server/issues/3539)) ([a69c422](https://github.com/rudderlabs/rudder-server/commit/a69c4223f733198ba0ca70795a8d1296465a8f0f))
* introduce goimports ([#3507](https://github.com/rudderlabs/rudder-server/issues/3507)) ([a69c422](https://github.com/rudderlabs/rudder-server/commit/a69c4223f733198ba0ca70795a8d1296465a8f0f))
* **jobsdb:** dsList lock performance improvements ([#3559](https://github.com/rudderlabs/rudder-server/issues/3559)) ([702ce95](https://github.com/rudderlabs/rudder-server/commit/702ce95c2ee63ec24662c2856d6e8031ab286409))
* **jobsdb:** tuning and improvements ([#3584](https://github.com/rudderlabs/rudder-server/issues/3584)) ([cfa6132](https://github.com/rudderlabs/rudder-server/commit/cfa613220d8d7dc47ebe90e372624b4151549c8e))
* load file upload ([#3552](https://github.com/rudderlabs/rudder-server/issues/3552)) ([a8abd1d](https://github.com/rudderlabs/rudder-server/commit/a8abd1db5b6a9b434dd3363b3f959302ecdfc60b))
* minor processor refactor for error handling and readability  ([#3534](https://github.com/rudderlabs/rudder-server/issues/3534)) ([8f4635d](https://github.com/rudderlabs/rudder-server/commit/8f4635d9b650ddedb6d3cfede2bdd56d18eb1767))
* minor refactor for readability ([8f4635d](https://github.com/rudderlabs/rudder-server/commit/8f4635d9b650ddedb6d3cfede2bdd56d18eb1767))
* move filemanager to rudder-go-kit ([#3517](https://github.com/rudderlabs/rudder-server/issues/3517)) ([9b82187](https://github.com/rudderlabs/rudder-server/commit/9b8218758c93164ed68bfd01013f3da5b5012f6e))
* remove unused code from warehouse ([#3567](https://github.com/rudderlabs/rudder-server/issues/3567)) ([a07cf9e](https://github.com/rudderlabs/rudder-server/commit/a07cf9e295f79aac073f2bdad22fd07b557c7869))
* retry on 408 response events ([#3617](https://github.com/rudderlabs/rudder-server/issues/3617)) ([6c44758](https://github.com/rudderlabs/rudder-server/commit/6c44758b1aadc2cb90d21efdb10acd85b9582c2e))
* **router:** penalise continuous non-productive pickup loops by sleeping ([#3571](https://github.com/rudderlabs/rudder-server/issues/3571)) ([b3050a7](https://github.com/rudderlabs/rudder-server/commit/b3050a7a425455e1b2b33fb508451d3fd1acdd8f))
* **router:** stop pickup iteration conditions ([#3582](https://github.com/rudderlabs/rudder-server/issues/3582)) ([9e7f117](https://github.com/rudderlabs/rudder-server/commit/9e7f117776bfdb488b1349c49c68ddb1ce7de303))
* support replay with iam role ([#3560](https://github.com/rudderlabs/rudder-server/issues/3560)) ([f471fb0](https://github.com/rudderlabs/rudder-server/commit/f471fb0e8c2b66282968f79cc191f9f219018d95))
* typo for workspaceId in stats ([#3566](https://github.com/rudderlabs/rudder-server/issues/3566)) ([8975dcc](https://github.com/rudderlabs/rudder-server/commit/8975dcc375691ff2a9f272c252adbeaab3c7261e))

## [1.10.0](https://github.com/rudderlabs/rudder-server/compare/v1.9.0...v1.10.0) (2023-06-23)


### Features

* add config param for batch router for name customize ([#3461](https://github.com/rudderlabs/rudder-server/issues/3461)) ([c16e692](https://github.com/rudderlabs/rudder-server/commit/c16e692da2e13d6b9f141bb06c70b84bce0a069c))
* error detail reporting ([#3265](https://github.com/rudderlabs/rudder-server/issues/3265)) ([34f4c0d](https://github.com/rudderlabs/rudder-server/commit/34f4c0d2a9fd14d2d436962020c50fc36e37c472))
* **router:** support for isolation modes using limiters ([#3379](https://github.com/rudderlabs/rudder-server/issues/3379)) ([fbe109f](https://github.com/rudderlabs/rudder-server/commit/fbe109f682fb0eac8f2797236bd1497caaddcca0))
* **warehouse:** staging file schema consolidation ([#3088](https://github.com/rudderlabs/rudder-server/issues/3088)) ([b245915](https://github.com/rudderlabs/rudder-server/commit/b245915a1c922856e37483ea751dc2c17705caf5))


### Bug Fixes

* **batchrouter:** batchrouter stops processing events for destinations where a destType-specific config option is set ([#3421](https://github.com/rudderlabs/rudder-server/issues/3421)) ([ee87636](https://github.com/rudderlabs/rudder-server/commit/ee87636c7ddf6672fad51c430d7bdd6b203bbfc1))
* clickhouse flaky test ([#3392](https://github.com/rudderlabs/rudder-server/issues/3392)) ([a89ef27](https://github.com/rudderlabs/rudder-server/commit/a89ef2712e1e0272ee02b76b31f8e6b5c2c406db))
* error extraction for errors in destination transformation ([#3499](https://github.com/rudderlabs/rudder-server/issues/3499)) ([5c43457](https://github.com/rudderlabs/rudder-server/commit/5c43457d8c2ef0776fd6677b3b8f28c87861b03e))
* flag for warehouse altering ([#3460](https://github.com/rudderlabs/rudder-server/issues/3460)) ([c23ffb2](https://github.com/rudderlabs/rudder-server/commit/c23ffb2a8ed7dd2f1cfc82339db2d881ae16f064))
* gateway flaky test ([#3356](https://github.com/rudderlabs/rudder-server/issues/3356)) ([b245915](https://github.com/rudderlabs/rudder-server/commit/b245915a1c922856e37483ea751dc2c17705caf5))
* **gateway:** use get method for /fetch-tables ([#3528](https://github.com/rudderlabs/rudder-server/issues/3528)) ([08cd99c](https://github.com/rudderlabs/rudder-server/commit/08cd99c11fddb257e0123f9fbd3fb857e927ca43))
* gw transient errors crash  ([#3397](https://github.com/rudderlabs/rudder-server/issues/3397)) ([6ad51e8](https://github.com/rudderlabs/rudder-server/commit/6ad51e8e7411584d61a546b8645e4bc1b88c1fbb))
* jobsforwarder panics with slice bounds out of range ([#3414](https://github.com/rudderlabs/rudder-server/issues/3414)) ([0bda13f](https://github.com/rudderlabs/rudder-server/commit/0bda13f3fb2ca7a7dd1efb3a029454118079e750))
* kafka flaky batching test ([#3447](https://github.com/rudderlabs/rudder-server/issues/3447)) ([fcd49e4](https://github.com/rudderlabs/rudder-server/commit/fcd49e4d09edf612a2e3b1f1c84033d4fcfadb76))
* migration fails with error pq: VACUUM cannot run inside a transaction block ([#3464](https://github.com/rudderlabs/rudder-server/issues/3464)) ([9e32802](https://github.com/rudderlabs/rudder-server/commit/9e328022f9adb6a8e31cccfa14cada97fad65f9e))
* regulation-worker flaky test ([#3374](https://github.com/rudderlabs/rudder-server/issues/3374)) ([b245915](https://github.com/rudderlabs/rudder-server/commit/b245915a1c922856e37483ea751dc2c17705caf5))
* respect user schema modification by user in warehouse ([#3419](https://github.com/rudderlabs/rudder-server/issues/3419)) ([fda4baf](https://github.com/rudderlabs/rudder-server/commit/fda4baf400f1e401516e01ac9d6144a21c07d713))
* router panics with limit for rt_pickup must be greater than 0 ([#3467](https://github.com/rudderlabs/rudder-server/issues/3467)) ([cc56b56](https://github.com/rudderlabs/rudder-server/commit/cc56b566b2f6180b5c73ab193be7653d2ad7139e))
* **router:** using wrong partition tag in limiter stats ([#3518](https://github.com/rudderlabs/rudder-server/issues/3518)) ([893504f](https://github.com/rudderlabs/rudder-server/commit/893504f90439e956d92a53ddf49ee5a29961772b))
* stats duplicated labels ([#3411](https://github.com/rudderlabs/rudder-server/issues/3411)) ([0bda13f](https://github.com/rudderlabs/rudder-server/commit/0bda13f3fb2ca7a7dd1efb3a029454118079e750))
* warehouse flaky test ([#3402](https://github.com/rudderlabs/rudder-server/issues/3402)) ([3f88f50](https://github.com/rudderlabs/rudder-server/commit/3f88f50ca017238fd4878da594d8b9662785b31c))
* warehouse proxy endpoints ([#3476](https://github.com/rudderlabs/rudder-server/issues/3476)) ([c23ffb2](https://github.com/rudderlabs/rudder-server/commit/c23ffb2a8ed7dd2f1cfc82339db2d881ae16f064))


### Miscellaneous

* add missing index warehouse load files table ([#3519](https://github.com/rudderlabs/rudder-server/issues/3519)) ([9dcea7b](https://github.com/rudderlabs/rudder-server/commit/9dcea7bd8db4a20ae1ee11f76ccc7e35c4324f0a))
* add resp body status check ([#3446](https://github.com/rudderlabs/rudder-server/issues/3446)) ([e0d7b6d](https://github.com/rudderlabs/rudder-server/commit/e0d7b6d32a16b3f58c3d4fce0ac32297941a713e))
* add support for detecting bot events in gateway ([#3504](https://github.com/rudderlabs/rudder-server/issues/3504)) ([51a4c45](https://github.com/rudderlabs/rudder-server/commit/51a4c459ab3fd7be5531ae1ae3acd75bf6559200))
* applying 1.9.3 hotfixes to main branch ([#3423](https://github.com/rudderlabs/rudder-server/issues/3423)) ([ee1630d](https://github.com/rudderlabs/rudder-server/commit/ee1630de55d45e29ba81d6239bc0ff6d0d7f64af))
* avoid querying a dataset in case AfterJobID falls after said dataset ([#3478](https://github.com/rudderlabs/rudder-server/issues/3478)) ([f612aae](https://github.com/rudderlabs/rudder-server/commit/f612aae091e65f1ccd1ae84dd0a3058685f6f26d))
* batch event schema messages for faster processing ([#3406](https://github.com/rudderlabs/rudder-server/issues/3406)) ([0bda13f](https://github.com/rudderlabs/rudder-server/commit/0bda13f3fb2ca7a7dd1efb3a029454118079e750))
* clean up warehouse indexes and queries ([#3448](https://github.com/rudderlabs/rudder-server/issues/3448)) ([7a3589a](https://github.com/rudderlabs/rudder-server/commit/7a3589afd411b73cf82fd0d46abcfe825a983298))
* cleanup for integration tests for warehouse ([#3412](https://github.com/rudderlabs/rudder-server/issues/3412)) ([3323427](https://github.com/rudderlabs/rudder-server/commit/332342744b2f7e77ac78ac961628c5a065d2ca74))
* **deps:** bump cloud.google.com/go/pubsub from 1.30.1 to 1.31.0 ([#3399](https://github.com/rudderlabs/rudder-server/issues/3399)) ([ef8e86c](https://github.com/rudderlabs/rudder-server/commit/ef8e86c784be5a31fdfe01684f53b64a79588e53))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.264 to 1.44.265 ([#3361](https://github.com/rudderlabs/rudder-server/issues/3361)) ([b245915](https://github.com/rudderlabs/rudder-server/commit/b245915a1c922856e37483ea751dc2c17705caf5))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.265 to 1.44.266 ([#3368](https://github.com/rudderlabs/rudder-server/issues/3368)) ([b245915](https://github.com/rudderlabs/rudder-server/commit/b245915a1c922856e37483ea751dc2c17705caf5))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.266 to 1.44.271 ([#3409](https://github.com/rudderlabs/rudder-server/issues/3409)) ([fc48d93](https://github.com/rudderlabs/rudder-server/commit/fc48d93a2b3643cde4633a069b8b5b2f038ae418))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.271 to 1.44.275 ([#3442](https://github.com/rudderlabs/rudder-server/issues/3442)) ([8b179b6](https://github.com/rudderlabs/rudder-server/commit/8b179b68d3444bb22ae97ad3f7d93a5fdafc0f57))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.275 to 1.44.280 ([#3481](https://github.com/rudderlabs/rudder-server/issues/3481)) ([9c0a4e7](https://github.com/rudderlabs/rudder-server/commit/9c0a4e78d06f154933762b98cb1a07458326a016))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.280 to 1.44.281 ([#3488](https://github.com/rudderlabs/rudder-server/issues/3488)) ([af72e90](https://github.com/rudderlabs/rudder-server/commit/af72e90dd4a3481bc755fc04659eb439245ec296))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.281 to 1.44.282 ([#3494](https://github.com/rudderlabs/rudder-server/issues/3494)) ([aa6e194](https://github.com/rudderlabs/rudder-server/commit/aa6e194b0950bb14d72714a1e39d5459ab8589f0))
* **deps:** bump github.com/databricks/databricks-sql-go from 1.2.0 to 1.3.0 ([#3466](https://github.com/rudderlabs/rudder-server/issues/3466)) ([3f187d9](https://github.com/rudderlabs/rudder-server/commit/3f187d9bc75b1dfbbfb96336e2f5e481e654762e))
* **deps:** bump github.com/golang-migrate/migrate/v4 from 4.15.2 to 4.16.1 ([#3441](https://github.com/rudderlabs/rudder-server/issues/3441)) ([ef16663](https://github.com/rudderlabs/rudder-server/commit/ef166634df0109a0386a29e2f06d259adbaad563))
* **deps:** bump github.com/golang-migrate/migrate/v4 from 4.16.1 to 4.16.2 ([#3480](https://github.com/rudderlabs/rudder-server/issues/3480)) ([7465dd4](https://github.com/rudderlabs/rudder-server/commit/7465dd4daa88104c1aef07b95b05cddd0fca639c))
* **deps:** bump github.com/hashicorp/go-retryablehttp from 0.7.2 to 0.7.4 ([#3457](https://github.com/rudderlabs/rudder-server/issues/3457)) ([b3cd0f6](https://github.com/rudderlabs/rudder-server/commit/b3cd0f635a0c273a3050204c5b9538a46b0a3f18))
* **deps:** bump github.com/hashicorp/golang-lru/v2 from 2.0.2 to 2.0.3 ([#3475](https://github.com/rudderlabs/rudder-server/issues/3475)) ([74b4163](https://github.com/rudderlabs/rudder-server/commit/74b4163e29999abd7d14802cc784fe387232b62d))
* **deps:** bump github.com/minio/minio-go/v7 from 7.0.52 to 7.0.53 ([#3370](https://github.com/rudderlabs/rudder-server/issues/3370)) ([b245915](https://github.com/rudderlabs/rudder-server/commit/b245915a1c922856e37483ea751dc2c17705caf5))
* **deps:** bump github.com/minio/minio-go/v7 from 7.0.53 to 7.0.56 ([#3437](https://github.com/rudderlabs/rudder-server/issues/3437)) ([dbd9bf1](https://github.com/rudderlabs/rudder-server/commit/dbd9bf19e75bf7ee5b6614dd26c3ee037262f341))
* **deps:** bump github.com/onsi/ginkgo/v2 from 2.9.5 to 2.9.7 ([#3449](https://github.com/rudderlabs/rudder-server/issues/3449)) ([1af6b90](https://github.com/rudderlabs/rudder-server/commit/1af6b90a01d1090dc061f0e34ebf3a017d789798))
* **deps:** bump github.com/onsi/ginkgo/v2 from 2.9.7 to 2.10.0 ([#3458](https://github.com/rudderlabs/rudder-server/issues/3458)) ([dacfdc8](https://github.com/rudderlabs/rudder-server/commit/dacfdc845c9a8e3f5740558655c84afc7e1df955))
* **deps:** bump github.com/onsi/gomega from 1.27.6 to 1.27.7 ([#3360](https://github.com/rudderlabs/rudder-server/issues/3360)) ([b245915](https://github.com/rudderlabs/rudder-server/commit/b245915a1c922856e37483ea751dc2c17705caf5))
* **deps:** bump github.com/onsi/gomega from 1.27.7 to 1.27.8 ([#3459](https://github.com/rudderlabs/rudder-server/issues/3459)) ([d64c405](https://github.com/rudderlabs/rudder-server/commit/d64c405a52e5d970fb8c8ba93d511e96f08859d9))
* **deps:** bump github.com/rudderlabs/rudder-go-kit from 0.14.3 to 0.15.0 ([#3473](https://github.com/rudderlabs/rudder-server/issues/3473)) ([6eea667](https://github.com/rudderlabs/rudder-server/commit/6eea667edcb1f291c4bb892ddcd88c2f672391d8))
* **deps:** bump github.com/snowflakedb/gosnowflake from 1.6.20 to 1.6.21 ([#3385](https://github.com/rudderlabs/rudder-server/issues/3385)) ([4a06f44](https://github.com/rudderlabs/rudder-server/commit/4a06f445275b755eeb90f8bb857a1f9baaa25f6f))
* **deps:** bump github.com/snowflakedb/gosnowflake from 1.6.21 to 1.6.22 ([#3503](https://github.com/rudderlabs/rudder-server/issues/3503)) ([0f9c816](https://github.com/rudderlabs/rudder-server/commit/0f9c816333eec0d386bf5dad0480db02c0b81c9b))
* **deps:** bump github.com/stretchr/testify from 1.8.2 to 1.8.3 ([#3359](https://github.com/rudderlabs/rudder-server/issues/3359)) ([b245915](https://github.com/rudderlabs/rudder-server/commit/b245915a1c922856e37483ea751dc2c17705caf5))
* **deps:** bump github.com/stretchr/testify from 1.8.3 to 1.8.4 ([#3450](https://github.com/rudderlabs/rudder-server/issues/3450)) ([f5367ed](https://github.com/rudderlabs/rudder-server/commit/f5367ed3aff0c8bcba985ce97390712df4be4068))
* **deps:** bump github.com/urfave/cli/v2 from 2.25.3 to 2.25.5 ([#3418](https://github.com/rudderlabs/rudder-server/issues/3418)) ([63a24eb](https://github.com/rudderlabs/rudder-server/commit/63a24ebbd78a9fd7f492acd85f06b838c9090ff2))
* **deps:** bump github.com/urfave/cli/v2 from 2.25.5 to 2.25.6 ([#3489](https://github.com/rudderlabs/rudder-server/issues/3489)) ([3a00ee6](https://github.com/rudderlabs/rudder-server/commit/3a00ee6b6372b7f43f5a9eb23170265c4fe6ec82))
* **deps:** bump golang.org/x/oauth2 from 0.8.0 to 0.9.0 ([#3495](https://github.com/rudderlabs/rudder-server/issues/3495)) ([5021989](https://github.com/rudderlabs/rudder-server/commit/5021989ad115e948c437c5e32000eb6afc177ed2))
* **deps:** bump golang.org/x/sync from 0.2.0 to 0.3.0 ([#3502](https://github.com/rudderlabs/rudder-server/issues/3502)) ([f3391d7](https://github.com/rudderlabs/rudder-server/commit/f3391d705ae9ab0c1e9c6254e4d669e4ae2b51b7))
* **deps:** bump google.golang.org/api from 0.122.0 to 0.123.0 ([#3362](https://github.com/rudderlabs/rudder-server/issues/3362)) ([b245915](https://github.com/rudderlabs/rudder-server/commit/b245915a1c922856e37483ea751dc2c17705caf5))
* **deps:** bump google.golang.org/api from 0.123.0 to 0.124.0 ([#3386](https://github.com/rudderlabs/rudder-server/issues/3386)) ([da6215c](https://github.com/rudderlabs/rudder-server/commit/da6215c495611444615ab18a8b7fa53adcdc3141))
* **deps:** bump google.golang.org/api from 0.124.0 to 0.125.0 ([#3427](https://github.com/rudderlabs/rudder-server/issues/3427)) ([a81b684](https://github.com/rudderlabs/rudder-server/commit/a81b684587a5085bc09e5dbc0abc48b661767db7))
* **deps:** bump google.golang.org/api from 0.125.0 to 0.126.0 ([#3472](https://github.com/rudderlabs/rudder-server/issues/3472)) ([0f573e4](https://github.com/rudderlabs/rudder-server/commit/0f573e49492b9bbee992826bacc80956bbefd640))
* **deps:** bump google.golang.org/api from 0.126.0 to 0.127.0 ([#3487](https://github.com/rudderlabs/rudder-server/issues/3487)) ([b525949](https://github.com/rudderlabs/rudder-server/commit/b52594963e536b247cb4fe634e299c1fa4244e1f))
* drop merged schema column ([#3493](https://github.com/rudderlabs/rudder-server/issues/3493)) ([ba797a4](https://github.com/rudderlabs/rudder-server/commit/ba797a42d3f837640ecd9795010be8cecc2d2ee1))
* fix flaky dedup test ([#3417](https://github.com/rudderlabs/rudder-server/issues/3417)) ([2f0a684](https://github.com/rudderlabs/rudder-server/commit/2f0a68424d779a5d860fdfd8ebf9a2c26bdb71ba))
* fix idle query ([#3430](https://github.com/rudderlabs/rudder-server/issues/3430)) ([3cf342d](https://github.com/rudderlabs/rudder-server/commit/3cf342d7360a5c1a0aa8a38653dff5903497e505))
* gateway health endpoint should return 503 if db is down ([#3351](https://github.com/rudderlabs/rudder-server/issues/3351)) ([e22c790](https://github.com/rudderlabs/rudder-server/commit/e22c7901a530e1a401c7096c856c7e8ad7ee2a1b))
* gateway stores singular event batches ([#3256](https://github.com/rudderlabs/rudder-server/issues/3256)) ([1ccec6e](https://github.com/rudderlabs/rudder-server/commit/1ccec6e6647213ecc0a98533931156080b6db9c6))
* getUploadsToProcess error handling ([#3380](https://github.com/rudderlabs/rudder-server/issues/3380)) ([b245915](https://github.com/rudderlabs/rudder-server/commit/b245915a1c922856e37483ea751dc2c17705caf5))
* jobsdb max age for jobs, cleanup routine ([#3420](https://github.com/rudderlabs/rudder-server/issues/3420)) ([5025a72](https://github.com/rudderlabs/rudder-server/commit/5025a72704bc469ed06023bbb27d351690f329a1))
* kafka manager errors ([#3465](https://github.com/rudderlabs/rudder-server/issues/3465)) ([21487c2](https://github.com/rudderlabs/rudder-server/commit/21487c2a35f81ba72810199a286ca938985102fb))
* make tests required for passing ([#3347](https://github.com/rudderlabs/rudder-server/issues/3347)) ([b245915](https://github.com/rudderlabs/rudder-server/commit/b245915a1c922856e37483ea751dc2c17705caf5))
* move suppression-backup-service from rudderlabs to rudderstack directory in dockerhub ([#3505](https://github.com/rudderlabs/rudder-server/issues/3505)) ([6c9b25b](https://github.com/rudderlabs/rudder-server/commit/6c9b25bc724c48e650cf3c2fb3a0ad8b367e3e2a))
* nil check for health handler ([#3500](https://github.com/rudderlabs/rudder-server/issues/3500)) ([195e2a0](https://github.com/rudderlabs/rudder-server/commit/195e2a029a5432e73713ce0f24757eb609c9f45f))
* pass context ([#3326](https://github.com/rudderlabs/rudder-server/issues/3326)) ([990a405](https://github.com/rudderlabs/rudder-server/commit/990a40510c1ecf88467ccb858d981a1643d3e590))
* periodically push zero output measurement for detecting stuck processing pipelines ([#3453](https://github.com/rudderlabs/rudder-server/issues/3453)) ([4116f37](https://github.com/rudderlabs/rudder-server/commit/4116f37881328fa019f398716503cd72b60896c8))
* **processor:** support multiple jobsdb writers when source isolation is enabled ([#3428](https://github.com/rudderlabs/rudder-server/issues/3428)) ([b25003d](https://github.com/rudderlabs/rudder-server/commit/b25003dd1b8715ff6dd6d3547bc0300a6d621c5e))
* remove deprecated merged schema field ([#3482](https://github.com/rudderlabs/rudder-server/issues/3482)) ([39a0915](https://github.com/rudderlabs/rudder-server/commit/39a091528a23b108aeb7402e8b15a58355b10e54))
* remove namespace tag from measurements ([#3468](https://github.com/rudderlabs/rudder-server/issues/3468)) ([a6ac7bd](https://github.com/rudderlabs/rudder-server/commit/a6ac7bd0c443d4e17d59faa24fc16c70e911bd5e))
* replace announcement header with data learning centre link ([#3358](https://github.com/rudderlabs/rudder-server/issues/3358)) ([b245915](https://github.com/rudderlabs/rudder-server/commit/b245915a1c922856e37483ea751dc2c17705caf5))
* revert drop merged schema column ([#3501](https://github.com/rudderlabs/rudder-server/issues/3501)) ([c8861ee](https://github.com/rudderlabs/rudder-server/commit/c8861eeecfb523436bbcf752d2bd654d10c5ae6e))
* **router:** observability on job iterator discards & stop iteration if throttled with destination isolation enabled [#3491](https://github.com/rudderlabs/rudder-server/issues/3491) ([66e32ad](https://github.com/rudderlabs/rudder-server/commit/66e32ad68fdb501a9b7eb42fa3145643ab0306e6))
* **router:** periodic flush during pickup ([#3497](https://github.com/rudderlabs/rudder-server/issues/3497)) ([1193acc](https://github.com/rudderlabs/rudder-server/commit/1193acc57cb3804351cbf76be2a352b6548461ec))
* set limits for event schema messages and discard messages above these limits ([#3435](https://github.com/rudderlabs/rudder-server/issues/3435)) ([b70c075](https://github.com/rudderlabs/rudder-server/commit/b70c0759bad104de8ecbf44f6d9dfbfb365b8d6c))
* source transformation failures stat ([#3524](https://github.com/rudderlabs/rudder-server/issues/3524)) ([1146217](https://github.com/rudderlabs/rudder-server/commit/1146217407938018655da13b14e06e7e5a5a5959))
* source transformation failures stat tag correction ([#3541](https://github.com/rudderlabs/rudder-server/issues/3541)) ([b17dec9](https://github.com/rudderlabs/rudder-server/commit/b17dec9dc6b4169331fe5f4f9eb7ba97f6b41ce6))
* split unit tests ([#3416](https://github.com/rudderlabs/rudder-server/issues/3416)) ([471a562](https://github.com/rudderlabs/rudder-server/commit/471a56230f8fe6ba8f8032c401d18f279dd4cd01))
* split unit tests ([#3492](https://github.com/rudderlabs/rudder-server/issues/3492)) ([1d0c720](https://github.com/rudderlabs/rudder-server/commit/1d0c720bff3d7fcb6205eb1f5554dff3dbadfc5b))
* tests coverage ([#3349](https://github.com/rudderlabs/rudder-server/issues/3349)) ([b245915](https://github.com/rudderlabs/rudder-server/commit/b245915a1c922856e37483ea751dc2c17705caf5))
* timeout for warehouse sql queries ([#3433](https://github.com/rudderlabs/rudder-server/issues/3433)) ([ca512a0](https://github.com/rudderlabs/rudder-server/commit/ca512a06c3a66b0307932132609786ba589ec787))
* upgrade golangci version and lint fixes ([#3443](https://github.com/rudderlabs/rudder-server/issues/3443)) ([3d03653](https://github.com/rudderlabs/rudder-server/commit/3d03653242b2a71b5309b5e33b02184a5a43fd7d))
* upgrade to badgerV4 ([#3340](https://github.com/rudderlabs/rudder-server/issues/3340)) ([3ecea32](https://github.com/rudderlabs/rudder-server/commit/3ecea32bbd88e105c380d3753558db05bd3e5507))
* using parquet-rudderlabs-go ([#3490](https://github.com/rudderlabs/rudder-server/issues/3490)) ([fbbf101](https://github.com/rudderlabs/rudder-server/commit/fbbf101faa2c1598aba643a4f9931af7a58e5caa))
* vaccum status tables if they cross threshold ([#3434](https://github.com/rudderlabs/rudder-server/issues/3434)) ([8d35882](https://github.com/rudderlabs/rudder-server/commit/8d35882d13f68bcc9ca3bc641fea96870c473096))

## [1.9.6](https://github.com/rudderlabs/rudder-server/compare/v1.9.5...v1.9.6) (2023-06-09)


### Bug Fixes

* warehouse proxy endpoints ([#3476](https://github.com/rudderlabs/rudder-server/issues/3476)) ([fda977f](https://github.com/rudderlabs/rudder-server/commit/fda977f9e440aaa21337ff620c8fb8fe68385b2a))

## [1.9.5](https://github.com/rudderlabs/rudder-server/compare/v1.9.4...v1.9.5) (2023-06-07)


### Bug Fixes

* flag for warehouse altering ([#3460](https://github.com/rudderlabs/rudder-server/issues/3460)) ([472d310](https://github.com/rudderlabs/rudder-server/commit/472d3102fd04e91da2e832737dbb42ba2671dc3c))

## [1.9.4](https://github.com/rudderlabs/rudder-server/compare/v1.9.3...v1.9.4) (2023-06-06)


### Miscellaneous

* add resp body status check ([#3446](https://github.com/rudderlabs/rudder-server/issues/3446)) ([b251b21](https://github.com/rudderlabs/rudder-server/commit/b251b217787b0b2c919378a40c950b8ea719d7be))

## [1.9.3](https://github.com/rudderlabs/rudder-server/compare/v1.9.2...v1.9.3) (2023-05-31)


### Bug Fixes

* **batchrouter:** batchrouter stops processing events for destinations where a destType-specific config option is set [#3421](https://github.com/rudderlabs/rudder-server/issues/3421) ([f2dc53c](https://github.com/rudderlabs/rudder-server/commit/f2dc53cf6a976c09c6c9f45b0b3d846fbcd55745))

## [1.9.2](https://github.com/rudderlabs/rudder-server/compare/v1.9.1...v1.9.2) (2023-05-29)


### Bug Fixes

* jobsforwarder panics with slice bounds out of range ([#3414](https://github.com/rudderlabs/rudder-server/issues/3414)) ([99b7e62](https://github.com/rudderlabs/rudder-server/commit/99b7e62ab9763236bddb7c58918cb67eda45156d))

## [1.9.1](https://github.com/rudderlabs/rudder-server/compare/v1.9.0...v1.9.1) (2023-05-29)


### Bug Fixes

* stats duplicated labels ([#3411](https://github.com/rudderlabs/rudder-server/issues/3411)) ([0beb455](https://github.com/rudderlabs/rudder-server/commit/0beb455f4065e006dcaa5ad5c94029c52872e45e))


### Miscellaneous

* batch event schema messages for faster processing ([#3406](https://github.com/rudderlabs/rudder-server/issues/3406)) ([e9f2174](https://github.com/rudderlabs/rudder-server/commit/e9f2174f83935c39f098731705be27ba803f03e2))

## [1.9.0](https://github.com/rudderlabs/rudder-server/compare/v1.8.0...v1.9.0) (2023-05-25)


### Features

* **batchrouter:** introduce isolation levels and concurrency limiters ([#3248](https://github.com/rudderlabs/rudder-server/issues/3248)) ([d90ea68](https://github.com/rudderlabs/rudder-server/commit/d90ea68178d8ad6175d0145568fd7e2d651ed760))
* support for incremental updates while fetching backend config ([#3175](https://github.com/rudderlabs/rudder-server/issues/3175)) ([9de904d](https://github.com/rudderlabs/rudder-server/commit/9de904d68ee122f4c2df4f1bf9335f9a851470fa))
* wh Endpoint To Fetch Tables Per Connection ([#3279](https://github.com/rudderlabs/rudder-server/issues/3279)) ([ea7d5ce](https://github.com/rudderlabs/rudder-server/commit/ea7d5ce8b8fe0b5e8f3f3e32b665d9b94232c58c))


### Bug Fixes

* batchrouter acquiring a read lock twice ([#3363](https://github.com/rudderlabs/rudder-server/issues/3363)) ([6fd8552](https://github.com/rudderlabs/rudder-server/commit/6fd855258daf1a4fbbd7130072d66e4e2e3d3d55))
* deltalake parquet datatype support ([#3393](https://github.com/rudderlabs/rudder-server/issues/3393)) ([0a6c85e](https://github.com/rudderlabs/rudder-server/commit/0a6c85ec913158169e341957c2bdbc2ffba3ba64))
* external table support for databricks validations ([#3378](https://github.com/rudderlabs/rudder-server/issues/3378)) ([acf0c47](https://github.com/rudderlabs/rudder-server/commit/acf0c47ece7195a445dab52029e773f41845e3f9))
* include source definition type when destination has UT ([#3338](https://github.com/rudderlabs/rudder-server/issues/3338))  ([1ab2f55](https://github.com/rudderlabs/rudder-server/commit/1ab2f553dec3b34f341fdcc707540d5758d69b09))
* kafka secret comes first ([#3307](https://github.com/rudderlabs/rudder-server/issues/3307)) ([19ceebb](https://github.com/rudderlabs/rudder-server/commit/19ceebb6f20c26630a407d33490ed13b72ccf083))
* limiter not respecting WithLimiterTags option ([#3367](https://github.com/rudderlabs/rudder-server/issues/3367)) ([9a3e6fc](https://github.com/rudderlabs/rudder-server/commit/9a3e6fc9432b5ab8d1d26b8ac4ec7e6b1bcdde10))
* max connections for warehouse slaves ([#3341](https://github.com/rudderlabs/rudder-server/issues/3341)) ([1ab2f55](https://github.com/rudderlabs/rudder-server/commit/1ab2f553dec3b34f341fdcc707540d5758d69b09))
* processor panicking during shutdown ([#3396](https://github.com/rudderlabs/rudder-server/issues/3396)) ([4e3981f](https://github.com/rudderlabs/rudder-server/commit/4e3981f31f669af127d88c5f5a78173db000d81d))
* schema forwarder records invalid json in statuses ([#3350](https://github.com/rudderlabs/rudder-server/issues/3350)) ([91b1902](https://github.com/rudderlabs/rudder-server/commit/91b1902973bd22be0994a7b3a3518b1778d79877))
* staging files status when insert ([#3332](https://github.com/rudderlabs/rudder-server/issues/3332)) ([fb7277f](https://github.com/rudderlabs/rudder-server/commit/fb7277f00ded6ccfeb4cd61becc6cdc9aef905aa))
* stash sleep ([#3312](https://github.com/rudderlabs/rudder-server/issues/3312)) ([19ceebb](https://github.com/rudderlabs/rudder-server/commit/19ceebb6f20c26630a407d33490ed13b72ccf083))


### Miscellaneous

* adaptive processor worker sleep time ([#3334](https://github.com/rudderlabs/rudder-server/issues/3334)) ([4a4f293](https://github.com/rudderlabs/rudder-server/commit/4a4f2931ccdd9266597845c5ee7b713424c34bc4))
* add toggle for backendconfig db caching ([#3320](https://github.com/rudderlabs/rudder-server/issues/3320)) ([0d198b8](https://github.com/rudderlabs/rudder-server/commit/0d198b81db518cc5a57ee35669560856b136a952))
* added logs to help debug suppression backup service issue ([#3249](https://github.com/rudderlabs/rudder-server/issues/3249)) ([a28984a](https://github.com/rudderlabs/rudder-server/commit/a28984a96b5550f3a3e79550f09d813f262a4a8b))
* cleanup fetch schema ([#3242](https://github.com/rudderlabs/rudder-server/issues/3242)) ([a28984a](https://github.com/rudderlabs/rudder-server/commit/a28984a96b5550f3a3e79550f09d813f262a4a8b))
* dedup based on message ID ([#3289](https://github.com/rudderlabs/rudder-server/issues/3289)) ([a28984a](https://github.com/rudderlabs/rudder-server/commit/a28984a96b5550f3a3e79550f09d813f262a4a8b))
* dedup based on message ID ([#3289](https://github.com/rudderlabs/rudder-server/issues/3289)) ([a2679d5](https://github.com/rudderlabs/rudder-server/commit/a2679d59d1c42e7fb289fa82e1d338753ddc3a75))
* **deps:** bump cloud.google.com/go/bigquery from 1.51.0 to 1.51.1 ([#3303](https://github.com/rudderlabs/rudder-server/issues/3303)) ([a28984a](https://github.com/rudderlabs/rudder-server/commit/a28984a96b5550f3a3e79550f09d813f262a4a8b))
* **deps:** bump cloud.google.com/go/bigquery from 1.51.1 to 1.51.2 ([#3309](https://github.com/rudderlabs/rudder-server/issues/3309)) ([465ad41](https://github.com/rudderlabs/rudder-server/commit/465ad41c2d8a4695bf00923b3b04cad0b31c686f))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.256 to 1.44.259 ([#3302](https://github.com/rudderlabs/rudder-server/issues/3302)) ([a28984a](https://github.com/rudderlabs/rudder-server/commit/a28984a96b5550f3a3e79550f09d813f262a4a8b))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.256 to 1.44.259 ([#3302](https://github.com/rudderlabs/rudder-server/issues/3302)) ([2476215](https://github.com/rudderlabs/rudder-server/commit/24762152d85c99a501b365844b44fa113ea8ecd1))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.259 to 1.44.261 ([#3316](https://github.com/rudderlabs/rudder-server/issues/3316)) ([f4abcb1](https://github.com/rudderlabs/rudder-server/commit/f4abcb17a4a2037411daf9d1dcbe65e2b31b86ab))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.261 to 1.44.262 ([#3322](https://github.com/rudderlabs/rudder-server/issues/3322)) ([a2dd313](https://github.com/rudderlabs/rudder-server/commit/a2dd313c97a127bf6d62e91ccb306518e79b07e5))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.262 to 1.44.264 ([#3343](https://github.com/rudderlabs/rudder-server/issues/3343)) ([de5c605](https://github.com/rudderlabs/rudder-server/commit/de5c605d7cc8633310ba630426af76cd6f3ae52e))
* **deps:** bump github.com/confluentinc/confluent-kafka-go/v2 from 2.1.0 to 2.1.1 ([#3266](https://github.com/rudderlabs/rudder-server/issues/3266)) ([a28984a](https://github.com/rudderlabs/rudder-server/commit/a28984a96b5550f3a3e79550f09d813f262a4a8b))
* **deps:** bump github.com/onsi/ginkgo/v2 from 2.9.4 to 2.9.5 ([#3336](https://github.com/rudderlabs/rudder-server/issues/3336)) ([8aefa7a](https://github.com/rudderlabs/rudder-server/commit/8aefa7a7fd0b1d54238a9964d85047a8d17401a0))
* **deps:** bump github.com/prometheus/common from 0.42.0 to 0.43.0 ([#3293](https://github.com/rudderlabs/rudder-server/issues/3293)) ([a28984a](https://github.com/rudderlabs/rudder-server/commit/a28984a96b5550f3a3e79550f09d813f262a4a8b))
* **deps:** bump github.com/rudderlabs/rudder-go-kit from 0.13.0 to 0.13.1 ([#3284](https://github.com/rudderlabs/rudder-server/issues/3284)) ([a28984a](https://github.com/rudderlabs/rudder-server/commit/a28984a96b5550f3a3e79550f09d813f262a4a8b))
* **deps:** bump github.com/rudderlabs/rudder-go-kit from 0.13.1 to 0.13.3 ([#3296](https://github.com/rudderlabs/rudder-server/issues/3296)) ([a28984a](https://github.com/rudderlabs/rudder-server/commit/a28984a96b5550f3a3e79550f09d813f262a4a8b))
* **deps:** bump github.com/segmentio/kafka-go from 0.4.39 to 0.4.40 ([#3294](https://github.com/rudderlabs/rudder-server/issues/3294)) ([a28984a](https://github.com/rudderlabs/rudder-server/commit/a28984a96b5550f3a3e79550f09d813f262a4a8b))
* **deps:** bump go.etcd.io/etcd/client/v3 from 3.5.8 to 3.5.9 ([#3323](https://github.com/rudderlabs/rudder-server/issues/3323)) ([c54f7d4](https://github.com/rudderlabs/rudder-server/commit/c54f7d496aaec106384a2d4f1a4b23c277a0a78f))
* **deps:** bump golang.org/x/oauth2 from 0.7.0 to 0.8.0 ([#3300](https://github.com/rudderlabs/rudder-server/issues/3300)) ([a28984a](https://github.com/rudderlabs/rudder-server/commit/a28984a96b5550f3a3e79550f09d813f262a4a8b))
* **deps:** bump golang.org/x/sync from 0.1.0 to 0.2.0 ([#3301](https://github.com/rudderlabs/rudder-server/issues/3301)) ([a28984a](https://github.com/rudderlabs/rudder-server/commit/a28984a96b5550f3a3e79550f09d813f262a4a8b))
* **deps:** bump golang.org/x/sync from 0.1.0 to 0.2.0 ([#3301](https://github.com/rudderlabs/rudder-server/issues/3301)) ([feb07aa](https://github.com/rudderlabs/rudder-server/commit/feb07aacc34f9bc0386728d900da441684ce52fd))
* **deps:** bump google.golang.org/api from 0.120.0 to 0.121.0 ([#3286](https://github.com/rudderlabs/rudder-server/issues/3286)) ([a28984a](https://github.com/rudderlabs/rudder-server/commit/a28984a96b5550f3a3e79550f09d813f262a4a8b))
* **deps:** bump google.golang.org/api from 0.121.0 to 0.122.0 ([#3310](https://github.com/rudderlabs/rudder-server/issues/3310)) ([d5a506a](https://github.com/rudderlabs/rudder-server/commit/d5a506a4743df6910a375fc7802eb317649c88eb))
* **deps:** bump google.golang.org/grpc from 1.54.0 to 1.55.0 ([#3283](https://github.com/rudderlabs/rudder-server/issues/3283)) ([a28984a](https://github.com/rudderlabs/rudder-server/commit/a28984a96b5550f3a3e79550f09d813f262a4a8b))
* fix flaky test ([#3325](https://github.com/rudderlabs/rudder-server/issues/3325)) ([22f2510](https://github.com/rudderlabs/rudder-server/commit/22f251062ad7225196eb4ef4773dffe25278a20b))
* go-kit v0.13.5 ([#3375](https://github.com/rudderlabs/rudder-server/issues/3375)) ([7352e64](https://github.com/rudderlabs/rudder-server/commit/7352e640813d448727404c7e0816945b36c296fe))
* include error message in error log ([#3348](https://github.com/rudderlabs/rudder-server/issues/3348)) ([bb01437](https://github.com/rudderlabs/rudder-server/commit/bb01437d77b8bac180b27bad3fdeea6d4418a517))
* increase default jobsdb operation timeouts ([#3172](https://github.com/rudderlabs/rudder-server/issues/3172)) ([a28984a](https://github.com/rudderlabs/rudder-server/commit/a28984a96b5550f3a3e79550f09d813f262a4a8b))
* **jobsdb:** granular table count and cache hit stats ([#3372](https://github.com/rudderlabs/rudder-server/issues/3372)) ([a481131](https://github.com/rudderlabs/rudder-server/commit/a481131eb0eddfa504d16cff591e22725ae72fe3))
* moved from gorilla to chi ([#3263](https://github.com/rudderlabs/rudder-server/issues/3263)) ([57231be](https://github.com/rudderlabs/rudder-server/commit/57231befe58b30ebba2b3a64ca1a60f8d749a679))
* rudder-go-kit v0.13.4 ([#3365](https://github.com/rudderlabs/rudder-server/issues/3365)) ([dfb8745](https://github.com/rudderlabs/rudder-server/commit/dfb8745166d5ecfb54a89398bfc15e5affe4ff8f))
* upgraded chi v1 middleware to v5 ([#3353](https://github.com/rudderlabs/rudder-server/issues/3353)) ([a1b37d1](https://github.com/rudderlabs/rudder-server/commit/a1b37d1e839cb0a6cb42cc6efd93c6c0f0c008ab))
* warehouse integration test improvements ([#3264](https://github.com/rudderlabs/rudder-server/issues/3264)) ([4f8f54d](https://github.com/rudderlabs/rudder-server/commit/4f8f54d16ccd4395b3b13b834f509aaabef032c9))

## [1.8.5](https://github.com/rudderlabs/rudder-server/compare/v1.8.4...v1.8.5) (2023-05-17)


### Bug Fixes

* max connections for warehouse slaves ([#3341](https://github.com/rudderlabs/rudder-server/issues/3341)) ([b355eb2](https://github.com/rudderlabs/rudder-server/commit/b355eb2e87aaf7985e1d225f9b24a7ff89b3c33b))

## [1.8.4](https://github.com/rudderlabs/rudder-server/compare/v1.8.3...v1.8.4) (2023-05-17)


### Bug Fixes

* include source definition type when destination has UT ([#3338](https://github.com/rudderlabs/rudder-server/issues/3338)) ([3343017](https://github.com/rudderlabs/rudder-server/commit/334301754f2862a75ab1b633475538cbb435e186))

## [1.8.3](https://github.com/rudderlabs/rudder-server/compare/v1.8.2...v1.8.3) (2023-05-12)


### Miscellaneous

* add toggle for backendconfig db caching ([#3320](https://github.com/rudderlabs/rudder-server/issues/3320)) ([e75fea0](https://github.com/rudderlabs/rudder-server/commit/e75fea005243e4c55127ac2c7a51bcd30ff20fa8))

## [1.8.2](https://github.com/rudderlabs/rudder-server/compare/v1.8.1...v1.8.2) (2023-05-10)


### Bug Fixes

* stash loop not sleeping when no jobs are present ([#3312](https://github.com/rudderlabs/rudder-server/issues/3312)) ([b446ae7](https://github.com/rudderlabs/rudder-server/commit/b446ae756fa96186326f2c1cf14c4756c50a64cd))

## [1.8.1](https://github.com/rudderlabs/rudder-server/compare/v1.8.0...v1.8.1) (2023-05-10)


### Bug Fixes

* kafka secret comes first ([#3307](https://github.com/rudderlabs/rudder-server/issues/3307)) ([757f608](https://github.com/rudderlabs/rudder-server/commit/757f6085d89ee08599e28c2218e110403d303f54))

## [1.8.0](https://github.com/rudderlabs/rudder-server/compare/v1.7.0...v1.8.0) (2023-05-09)


### Features

* databricks compatible go driver ([#3148](https://github.com/rudderlabs/rudder-server/issues/3148)) ([7660520](https://github.com/rudderlabs/rudder-server/commit/76605201e3af7db8b9497475896412be13b602bf))
* **destination:** support event filtering in a scalable way for hybrid & cloud modes ([#3188](https://github.com/rudderlabs/rudder-server/issues/3188)) ([2c2c0e1](https://github.com/rudderlabs/rudder-server/commit/2c2c0e1d305dfecc2bc141ede0e01e58b7d918d3))
* embed avro schema id ([#3118](https://github.com/rudderlabs/rudder-server/issues/3118)) ([8c98631](https://github.com/rudderlabs/rudder-server/commit/8c98631f30d5bd54d9cc9adfbee0e805ff87403b))
* kafka compression ([#3179](https://github.com/rudderlabs/rudder-server/issues/3179)) ([acb3918](https://github.com/rudderlabs/rudder-server/commit/acb3918cd1282825c0cc0a17a208cbd565a839c1))
* modifed kafka to use config received from config-be. ([#3205](https://github.com/rudderlabs/rudder-server/issues/3205)) ([0d1c75f](https://github.com/rudderlabs/rudder-server/commit/0d1c75f6e70b365701558660e5f81043b60d6d0e))
* **processor:** enhance reports to hold transformation and tracking plan metrics ([#3138](https://github.com/rudderlabs/rudder-server/issues/3138)) ([865ad6c](https://github.com/rudderlabs/rudder-server/commit/865ad6c0814c317a4ea2f952b4c24026c570b435))
* **processor:** forward events to new events-schema jobsDB ([#3201](https://github.com/rudderlabs/rudder-server/issues/3201)) ([5a69ce9](https://github.com/rudderlabs/rudder-server/commit/5a69ce97860cb51b20b181e73e35254c87ba4933))
* **router:** limit number of jobs with the same ordering key in worker's queue ([#3243](https://github.com/rudderlabs/rudder-server/issues/3243)) ([ed5722d](https://github.com/rudderlabs/rudder-server/commit/ed5722df3f95e2ce897209ab043d6fbb760f5308))
* rudder-server modification to use suppression-backup service. ([#3116](https://github.com/rudderlabs/rudder-server/issues/3116)) ([daf3e26](https://github.com/rudderlabs/rudder-server/commit/daf3e26f9351607e8ee841213b189b4286f592cf))
* schema forwarder ([#3146](https://github.com/rudderlabs/rudder-server/issues/3146)) ([9accebf](https://github.com/rudderlabs/rudder-server/commit/9accebf25c86eefd1f3b5ccee368e6ce61a7fe78))
* source level isolation at processor ([#3187](https://github.com/rudderlabs/rudder-server/issues/3187)) ([a3f687e](https://github.com/rudderlabs/rudder-server/commit/a3f687e8eed7a6f6cb32d20d71318986301c0da1))
* suppression backup service ([#2910](https://github.com/rudderlabs/rudder-server/issues/2910)) ([5b68307](https://github.com/rudderlabs/rudder-server/commit/5b6830781b486fffc864a851814419b795593351))
* update transformer image to rudderstack org ([#3115](https://github.com/rudderlabs/rudder-server/issues/3115)) ([8f74bbb](https://github.com/rudderlabs/rudder-server/commit/8f74bbb55fdb2d172352e2dbe54c9f64e8915edd))
* **warehouse:** middleware for sql warehouse integrations queries ([#3190](https://github.com/rudderlabs/rudder-server/issues/3190)) ([85f064a](https://github.com/rudderlabs/rudder-server/commit/85f064a35c6a6767ec2f0a867985d681bb8ae955))
* **warehouse:** warehouse schema repository ([#3087](https://github.com/rudderlabs/rudder-server/issues/3087)) ([7becd87](https://github.com/rudderlabs/rudder-server/commit/7becd873521f40ffc2f5405c52815ae076c9e9c4))


### Bug Fixes

* add externalID to S3 file uploader config ([#3153](https://github.com/rudderlabs/rudder-server/issues/3153)) ([d7ac3a8](https://github.com/rudderlabs/rudder-server/commit/d7ac3a809d9023f0ddf7e20ed8c680369deec3b9))
* add mandatory env for shopify oss ([#3227](https://github.com/rudderlabs/rudder-server/issues/3227)) ([460890d](https://github.com/rudderlabs/rudder-server/commit/460890d29ab4d897faca18da0717dae6fac24aba))
* add numeric scale precision to snowflake ([#3239](https://github.com/rudderlabs/rudder-server/issues/3239)) ([ef127ef](https://github.com/rudderlabs/rudder-server/commit/ef127ef360d5195463fd63cef777c433e4527edb))
* controller conn ([#3142](https://github.com/rudderlabs/rudder-server/issues/3142)) ([f65a67a](https://github.com/rudderlabs/rudder-server/commit/f65a67ac94fbd22d50b5e2dc0213368668d1a4dd))
* databricks retries ([#3305](https://github.com/rudderlabs/rudder-server/issues/3305)) ([6cacb2e](https://github.com/rudderlabs/rudder-server/commit/6cacb2ee0a6237345ff7302fb86483a631cde46c))
* error messages map !initialized in gateway ([#3191](https://github.com/rudderlabs/rudder-server/issues/3191)) ([03cd911](https://github.com/rudderlabs/rudder-server/commit/03cd911ddb9591192bed3d725e4f4165291a8fa4))
* identity tables load files are not generated ([0aab933](https://github.com/rudderlabs/rudder-server/commit/0aab933f0ab612965748780caf243e1a8d094ebb))
* illegal job order with maxRetriesLimitReached ([#3163](https://github.com/rudderlabs/rudder-server/issues/3163)) ([f328e43](https://github.com/rudderlabs/rudder-server/commit/f328e43a68147c56fe8f446cf9d1e3614be8363b))
* kafka with CP admin client ([#3297](https://github.com/rudderlabs/rudder-server/issues/3297)) ([c9fcb8c](https://github.com/rudderlabs/rudder-server/commit/c9fcb8c6c0925691f7a8e782114d71ca22fa84e2))
* no need for setup during warehouse crash recovery ([#3203](https://github.com/rudderlabs/rudder-server/issues/3203)) ([1f7d542](https://github.com/rudderlabs/rudder-server/commit/1f7d5428bbf66ba4a19271b3e91825247ec5e9e4))
* postgres support for loading users and identifies in same transactions ([#3237](https://github.com/rudderlabs/rudder-server/issues/3237)) ([2c3697a](https://github.com/rudderlabs/rudder-server/commit/2c3697a62ccb4dfcd2e1c7a70fba65b523921975))
* redshift staging table creation ([#3180](https://github.com/rudderlabs/rudder-server/issues/3180)) ([8ec737d](https://github.com/rudderlabs/rudder-server/commit/8ec737dd5a0474407ac8f67f79242dd4e2f8f1f3))
* remove logging in messages potentially leaking creds ([#3195](https://github.com/rudderlabs/rudder-server/issues/3195)) ([04a31a0](https://github.com/rudderlabs/rudder-server/commit/04a31a0ce984006c3fad574555a4ecfea053d508))
* roleBasedAuth parameter wasn't being set correctly ([#3134](https://github.com/rudderlabs/rudder-server/issues/3134)) ([c2f6dd8](https://github.com/rudderlabs/rudder-server/commit/c2f6dd8ec8c647e95f9b3b0d9b0e0dd89d3f9c2c))
* stash loop is not sleeping even though query limits are not being reached ([#3291](https://github.com/rudderlabs/rudder-server/issues/3291)) ([5a0947e](https://github.com/rudderlabs/rudder-server/commit/5a0947ee9f853e7b2b449126c7f07d9edd3f457b))
* stats come first ([#3159](https://github.com/rudderlabs/rudder-server/issues/3159)) ([c7210fa](https://github.com/rudderlabs/rudder-server/commit/c7210fa0a80383a4b22efca18a014ddb2bba2e7b))
* update lo to slices in eventfilter package ([#3238](https://github.com/rudderlabs/rudder-server/issues/3238)) ([0a91574](https://github.com/rudderlabs/rudder-server/commit/0a9157422e7670a28906119007e61f1aa1aab4a8))
* **warehouse:** all staging files processing failed ([#3137](https://github.com/rudderlabs/rudder-server/issues/3137)) ([9dc4b8f](https://github.com/rudderlabs/rudder-server/commit/9dc4b8f44e9913e1d34b41a625af4e29043cb960))
* **warehouse:** table uploads were not getting updated ([6dec777](https://github.com/rudderlabs/rudder-server/commit/6dec777f3d0cc51d069c1392baed0ac3c2fe4a6d))


### Miscellaneous

* access denied for s3 datalake ([#3186](https://github.com/rudderlabs/rudder-server/issues/3186)) ([29c818a](https://github.com/rudderlabs/rudder-server/commit/29c818ac206fce60dc5344a58f2becabd4483682))
* add metrics for file sizes for badgerDB ([#3092](https://github.com/rudderlabs/rudder-server/issues/3092)) ([f659b49](https://github.com/rudderlabs/rudder-server/commit/f659b49d1171fe02246370135a3349b71a78659d))
* add sql middleware to for warehouse ([#3212](https://github.com/rudderlabs/rudder-server/issues/3212)) ([b8bc531](https://github.com/rudderlabs/rudder-server/commit/b8bc53132c3f50727b5e18ef0dab6308fed9c145))
* added postgres legacy and new implementation tests ([#3216](https://github.com/rudderlabs/rudder-server/issues/3216)) ([e22428c](https://github.com/rudderlabs/rudder-server/commit/e22428c19ab83b0ce92f47015cfb88ecd259ff59))
* added threshold for commit for sqlwrapper ([#3273](https://github.com/rudderlabs/rudder-server/issues/3273)) ([a4f3b56](https://github.com/rudderlabs/rudder-server/commit/a4f3b56d5b90f42a2f3e68cb94a5a41f21146dc3))
* added transactions to sqlquerywrapper ([#3231](https://github.com/rudderlabs/rudder-server/issues/3231)) ([bba4894](https://github.com/rudderlabs/rudder-server/commit/bba48948b5e7e68bac791f3ce4e8a83fcc1e4be4))
* adding BeginTx to sqlwrapper ([#3260](https://github.com/rudderlabs/rudder-server/issues/3260)) ([d4b30d6](https://github.com/rudderlabs/rudder-server/commit/d4b30d6506a3f7fa5b5dc0452d9593286f99e99b))
* addressing snyk vulnerabilities ([#3224](https://github.com/rudderlabs/rudder-server/issues/3224)) ([9f5dc99](https://github.com/rudderlabs/rudder-server/commit/9f5dc99325279ad672010e2a56918d7a09470d6f))
* bigquery query rate limited ([#3185](https://github.com/rudderlabs/rudder-server/issues/3185)) ([60437df](https://github.com/rudderlabs/rudder-server/commit/60437df5913edbe96ea032bf058077aa083644a1))
* bq column count error mappings ([#3184](https://github.com/rudderlabs/rudder-server/issues/3184)) ([0b47f65](https://github.com/rudderlabs/rudder-server/commit/0b47f6542d8b17474bb75c3bb1e2db87bb7538bb))
* bump github.com/rudderlabs/sql-tunnels from 0.1.2 to 0.1.3 ([#3225](https://github.com/rudderlabs/rudder-server/issues/3225)) ([698fe5e](https://github.com/rudderlabs/rudder-server/commit/698fe5e925361cf45c3c3aaad2a7b9823104d1c1))
* bump kafka-go and gosnowflake ([#3217](https://github.com/rudderlabs/rudder-server/issues/3217)) ([1b4698e](https://github.com/rudderlabs/rudder-server/commit/1b4698e3aad3dcc80b1c87dbab9f112684ae52aa))
* change stash defaults ([#3136](https://github.com/rudderlabs/rudder-server/issues/3136)) ([e2f019d](https://github.com/rudderlabs/rudder-server/commit/e2f019d8f833e418af874451d180e8fee9fb5b44))
* cleanup of unnecessary connection-tester ([#3208](https://github.com/rudderlabs/rudder-server/issues/3208)) ([4204f7a](https://github.com/rudderlabs/rudder-server/commit/4204f7a65eb8e45547b1098b340a41975a18d0cc))
* cleanup warehouse handlers ([#3211](https://github.com/rudderlabs/rudder-server/issues/3211)) ([f65f0e7](https://github.com/rudderlabs/rudder-server/commit/f65f0e76ea9c3eef39f0483c8a026614004cdab1))
* deltalake parquet support ([#3135](https://github.com/rudderlabs/rudder-server/issues/3135)) ([f54b9fd](https://github.com/rudderlabs/rudder-server/commit/f54b9fd577fcc7a3589bfd7d5106936783188e10))
* **deps:** bump cloud.google.com/go/bigquery from 1.46.0 to 1.50.0 ([#3171](https://github.com/rudderlabs/rudder-server/issues/3171)) ([07cde26](https://github.com/rudderlabs/rudder-server/commit/07cde26dc9312290cc3d73e2ac24f31490b6e80b))
* **deps:** bump cloud.google.com/go/pubsub from 1.30.0 to 1.30.1 ([#3277](https://github.com/rudderlabs/rudder-server/issues/3277)) ([c9d12c1](https://github.com/rudderlabs/rudder-server/commit/c9d12c1df21a83d462508dfbb9c656218cd1b7c1))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.245 to 1.44.246 ([#3229](https://github.com/rudderlabs/rudder-server/issues/3229)) ([cae0093](https://github.com/rudderlabs/rudder-server/commit/cae00931e9e0a12ee6a4e9ad2391dddf136cd03f))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.246 to 1.44.252 ([#3254](https://github.com/rudderlabs/rudder-server/issues/3254)) ([42ee1b5](https://github.com/rudderlabs/rudder-server/commit/42ee1b502f1db183ff645baf0a73baf1c671657e))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.252 to 1.44.253 ([#3258](https://github.com/rudderlabs/rudder-server/issues/3258)) ([be1fef9](https://github.com/rudderlabs/rudder-server/commit/be1fef98fd9751111eb5c849258342817b299a4d))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.253 to 1.44.254 ([#3261](https://github.com/rudderlabs/rudder-server/issues/3261)) ([0f87463](https://github.com/rudderlabs/rudder-server/commit/0f8746308d4d1412c9f36c8bbe95642e428eea73))
* **deps:** bump github.com/aws/aws-sdk-go from 1.44.254 to 1.44.256 ([#3276](https://github.com/rudderlabs/rudder-server/issues/3276)) ([804ec2c](https://github.com/rudderlabs/rudder-server/commit/804ec2c692cc10a285186286fc3bcefdeee68820))
* **deps:** bump github.com/databricks/databricks-sql-go from 1.1.0 to 1.2.0 ([#3234](https://github.com/rudderlabs/rudder-server/issues/3234)) ([7b7cfe7](https://github.com/rudderlabs/rudder-server/commit/7b7cfe7508974e7b16ebf1abdf05af31dcdf4d64))
* **deps:** bump github.com/docker/docker from 20.10.21+incompatible to 23.0.3+incompatible ([#3167](https://github.com/rudderlabs/rudder-server/issues/3167)) ([0600834](https://github.com/rudderlabs/rudder-server/commit/06008346a0b305c25b1303f2d6ff91586c2812c6))
* **deps:** bump github.com/lib/pq from 1.10.8 to 1.10.9 ([#3247](https://github.com/rudderlabs/rudder-server/issues/3247)) ([15baff9](https://github.com/rudderlabs/rudder-server/commit/15baff9439b2b99070b5c774492f58c4f9dc8a02))
* **deps:** bump github.com/onsi/ginkgo/v2 from 2.9.2 to 2.9.4 ([#3278](https://github.com/rudderlabs/rudder-server/issues/3278)) ([114f710](https://github.com/rudderlabs/rudder-server/commit/114f710cec0dedb0e2d4ae0255495e37409dfe18))
* **deps:** bump github.com/onsi/gomega from 1.27.1 to 1.27.6 ([#3213](https://github.com/rudderlabs/rudder-server/issues/3213)) ([48e6913](https://github.com/rudderlabs/rudder-server/commit/48e6913e630e198cf9139e6042a0a7b90f48a463))
* **deps:** bump github.com/opencontainers/runc from 1.1.4 to 1.1.5 ([#3140](https://github.com/rudderlabs/rudder-server/issues/3140)) ([e3bd948](https://github.com/rudderlabs/rudder-server/commit/e3bd94844d88df7e249d6577df7a5d7b5febe664))
* **deps:** bump github.com/rudderlabs/sql-tunnels from 0.1.2 to 0.1.3 ([698fe5e](https://github.com/rudderlabs/rudder-server/commit/698fe5e925361cf45c3c3aaad2a7b9823104d1c1))
* **deps:** bump github.com/samber/lo from 1.37.0 to 1.38.1 ([#3194](https://github.com/rudderlabs/rudder-server/issues/3194)) ([d66b63f](https://github.com/rudderlabs/rudder-server/commit/d66b63f639942610e6390cf8f620e786a6795a89))
* **deps:** bump github.com/shirou/gopsutil/v3 from 3.23.1 to 3.23.3 ([#3170](https://github.com/rudderlabs/rudder-server/issues/3170)) ([e9bb277](https://github.com/rudderlabs/rudder-server/commit/e9bb2771f0e53eba5d66bf8d04023a4abab5538f))
* **deps:** bump github.com/shirou/gopsutil/v3 from 3.23.3 to 3.23.4 ([#3259](https://github.com/rudderlabs/rudder-server/issues/3259)) ([4eb3a64](https://github.com/rudderlabs/rudder-server/commit/4eb3a6454b61c52e4820ad4a5ac9281d77f554f6))
* **deps:** bump github.com/stretchr/testify from 1.8.1 to 1.8.2 ([#3082](https://github.com/rudderlabs/rudder-server/issues/3082)) ([109b652](https://github.com/rudderlabs/rudder-server/commit/109b6526d816d03fa55287d8e62549a2957fa24a))
* **deps:** bump github.com/urfave/cli/v2 from 2.25.1 to 2.25.3 ([#3262](https://github.com/rudderlabs/rudder-server/issues/3262)) ([b1bab9a](https://github.com/rudderlabs/rudder-server/commit/b1bab9a94aceedd3f6fd98a1c5868d3609d16db1))
* **deps:** bump go.uber.org/automaxprocs from 1.5.1 to 1.5.2 ([#3193](https://github.com/rudderlabs/rudder-server/issues/3193)) ([833a4f7](https://github.com/rudderlabs/rudder-server/commit/833a4f7dfc10e1fd9f171476ef9c22e912ae3d80))
* **deps:** bump golang.org/x/oauth2 from 0.6.0 to 0.7.0 ([#3196](https://github.com/rudderlabs/rudder-server/issues/3196)) ([10b62ea](https://github.com/rudderlabs/rudder-server/commit/10b62eabcde2d210cc225fad9c068424b99f3388))
* **deps:** bump google.golang.org/api from 0.110.0 to 0.116.0 ([#3177](https://github.com/rudderlabs/rudder-server/issues/3177)) ([4227912](https://github.com/rudderlabs/rudder-server/commit/42279124fb85f62c902ea25e733eb612e8fabea6))
* **deps:** bump google.golang.org/api from 0.118.0 to 0.120.0 ([#3246](https://github.com/rudderlabs/rudder-server/issues/3246)) ([a05ae14](https://github.com/rudderlabs/rudder-server/commit/a05ae1402568a5e6d396c3ebd004d18df9946614))
* disable KeepAlives by default in transformer HTTP clients ([#3147](https://github.com/rudderlabs/rudder-server/issues/3147)) ([6c308c4](https://github.com/rudderlabs/rudder-server/commit/6c308c45155f63db180d682df7385172bf4ce5c8))
* enable backoff when event ordering is disabled ([#3121](https://github.com/rudderlabs/rudder-server/issues/3121)) ([bbc14c1](https://github.com/rudderlabs/rudder-server/commit/bbc14c1c2d5bce82f13e8c179c7aa8a430ffa797))
* enable setting of `embedAvroSchemaID` from config ([#3282](https://github.com/rudderlabs/rudder-server/issues/3282)) ([e2d729d](https://github.com/rudderlabs/rudder-server/commit/e2d729d4200345b07b85f1509e4094f74cac0e8d))
* error enrichment for redshift ([#3182](https://github.com/rudderlabs/rudder-server/issues/3182)) ([3e8a962](https://github.com/rudderlabs/rudder-server/commit/3e8a962a54947be3519798fc287be34eb3f5f4ee))
* fix deadlock issue uploader ([#3272](https://github.com/rudderlabs/rudder-server/issues/3272)) ([71b5ac8](https://github.com/rudderlabs/rudder-server/commit/71b5ac8f388645396af29da30f9e8fd3cc5e1923))
* fix typecast panic ([#3269](https://github.com/rudderlabs/rudder-server/issues/3269)) ([e0280e4](https://github.com/rudderlabs/rudder-server/commit/e0280e4bf35323844fc0436a56f4803a739b8cd7))
* improve pending events api ([#3253](https://github.com/rudderlabs/rudder-server/issues/3253)) ([3704619](https://github.com/rudderlabs/rudder-server/commit/3704619cd2cac41f02d05fc945dc7d73de9dfcb3))
* initiate db handle warehouse slave ([#3270](https://github.com/rudderlabs/rudder-server/issues/3270)) ([bb897b4](https://github.com/rudderlabs/rudder-server/commit/bb897b4cb8857db0d885865775e497e30cc78ef4))
* kafka batching ([#3151](https://github.com/rudderlabs/rudder-server/issues/3151)) ([cdbbc7f](https://github.com/rudderlabs/rudder-server/commit/cdbbc7f1cb929a7221c1181ee7d3f47cbce09673))
* kit v0.12.0 ([#3209](https://github.com/rudderlabs/rudder-server/issues/3209)) ([1475ece](https://github.com/rudderlabs/rudder-server/commit/1475ece547a917f140e935f7ad1afe7ca419159e))
* lock bitnami test image versions ([#3232](https://github.com/rudderlabs/rudder-server/issues/3232)) ([7087f63](https://github.com/rudderlabs/rudder-server/commit/7087f636488f4c31505de37adc5a74248cf30f87))
* otel buckets ([#3120](https://github.com/rudderlabs/rudder-server/issues/3120)) ([803ac03](https://github.com/rudderlabs/rudder-server/commit/803ac032c151ad5f119f36d5ef16d51641111f09))
* refactor regulation worker integration test ([#3230](https://github.com/rudderlabs/rudder-server/issues/3230)) ([381ca72](https://github.com/rudderlabs/rudder-server/commit/381ca720c1bed91459679d42ca906ea9050e45dd))
* remove global pkglogger from warehouse integrations ([#3202](https://github.com/rudderlabs/rudder-server/issues/3202)) ([1211e51](https://github.com/rudderlabs/rudder-server/commit/1211e51aef0f7567d257e671997c76463e750da9))
* remove jobsdb status handler ([#3192](https://github.com/rudderlabs/rudder-server/issues/3192)) ([73c295a](https://github.com/rudderlabs/rudder-server/commit/73c295a4fd747604f8429186018bc8d318326baf))
* remove readonlyjobsdb and some status handlers ([#3168](https://github.com/rudderlabs/rudder-server/issues/3168)) ([7d82354](https://github.com/rudderlabs/rudder-server/commit/7d82354fa539399282dd29720711e6fec156061d))
* replace readme header link with slack link ([#3183](https://github.com/rudderlabs/rudder-server/issues/3183)) ([db9fdc5](https://github.com/rudderlabs/rudder-server/commit/db9fdc5afb3a7342a0ab54fb7793222b5affbc1d))
* restore sample configuration files ([#3122](https://github.com/rudderlabs/rudder-server/issues/3122)) ([0ac3a6e](https://github.com/rudderlabs/rudder-server/commit/0ac3a6e0cd24fce8efb13e9bd2fbd799ee15f300))
* **router:** don't include job in metadata during transformation requests ([#3111](https://github.com/rudderlabs/rudder-server/issues/3111)) ([d2910d2](https://github.com/rudderlabs/rudder-server/commit/d2910d2babbb5b2ed62dc610d407aa2f186e0c99))
* **router:** skip full workers during the generator loop ([#3206](https://github.com/rudderlabs/rudder-server/issues/3206)) ([bed02f7](https://github.com/rudderlabs/rudder-server/commit/bed02f7caef90839b231ec5e2477501d2357066f))
* start server in normal mode when there is no instruction by scheduler ([#3103](https://github.com/rudderlabs/rudder-server/issues/3103)) ([bad6a82](https://github.com/rudderlabs/rudder-server/commit/bad6a82857edc2b206c62bc466f08c3167f61aa6))
* stop warehouse panics ([#3105](https://github.com/rudderlabs/rudder-server/issues/3105)) ([7becd87](https://github.com/rudderlabs/rudder-server/commit/7becd873521f40ffc2f5405c52815ae076c9e9c4))
* updating error mappings ([#3150](https://github.com/rudderlabs/rudder-server/issues/3150)) ([0851cb9](https://github.com/rudderlabs/rudder-server/commit/0851cb9e31736c441b0d32e5942f8f8fe325cfe1))
* upgrade direct dependencies ([#3223](https://github.com/rudderlabs/rudder-server/issues/3223)) ([309727d](https://github.com/rudderlabs/rudder-server/commit/309727d7fdfaf9ab9d94ddc83ccfb95c521cf1ae))
* upgrading workflow to use action v3. ([#3164](https://github.com/rudderlabs/rudder-server/issues/3164)) ([f7cf6c9](https://github.com/rudderlabs/rudder-server/commit/f7cf6c96f23538df81b29e039af76d7af01dab67))
* use rudder-go-kit ([#3104](https://github.com/rudderlabs/rudder-server/issues/3104)) ([7becd87](https://github.com/rudderlabs/rudder-server/commit/7becd873521f40ffc2f5405c52815ae076c9e9c4))
* use the common PAT for release-please ([#3204](https://github.com/rudderlabs/rudder-server/issues/3204)) ([14e3b91](https://github.com/rudderlabs/rudder-server/commit/14e3b91fd50431de34e0644e35a32cab7173b139))
* **warehouse:** cleanup for test connection ([#3226](https://github.com/rudderlabs/rudder-server/issues/3226)) ([51c1ac0](https://github.com/rudderlabs/rudder-server/commit/51c1ac0a767738fd6e4f15251830e07a51d0f6c3))
* **warehouse:** snowflake application identifier ([#3124](https://github.com/rudderlabs/rudder-server/issues/3124)) ([cdff792](https://github.com/rudderlabs/rudder-server/commit/cdff792dee438d9981d30e662a1ff2715227361c))

## [1.7.3](https://github.com/rudderlabs/rudder-server/compare/v1.7.2...v1.7.3) (2023-04-04)


### Bug Fixes

* add externalID to S3 file uploader config ([#3153](https://github.com/rudderlabs/rudder-server/issues/3153)) ([355dda2](https://github.com/rudderlabs/rudder-server/commit/355dda276470721c39b9a729f4ae019db9c64135))

## [1.7.2](https://github.com/rudderlabs/rudder-server/compare/v1.7.1...v1.7.2) (2023-03-30)


### Bug Fixes

* identity tables load files are not generated ([be569c1](https://github.com/rudderlabs/rudder-server/commit/be569c13db4f34286c05295dfffdfcc95c9d3863))

## [1.7.1](https://github.com/rudderlabs/rudder-server/compare/v1.7.0...v1.7.1) (2023-03-24)


### Bug Fixes

* **warehouse:** table uploads were not getting updated ([abb8bfb](https://github.com/rudderlabs/rudder-server/commit/abb8bfb3c1ed77584d75c50e4bbc2f305aa4ea69))

## [1.7.0](https://github.com/rudderlabs/rudder-server/compare/v1.6.0...v1.7.0) (2023-03-17)


### Features

* default retention period set to 7 days for rudder backups ([#3038](https://github.com/rudderlabs/rudder-server/issues/3038)) ([0d9af35](https://github.com/rudderlabs/rudder-server/commit/0d9af35aa8fcc690b4c8601ae8f59bb86fcae9ec))
* **gateway:** support new event type extract ([#2999](https://github.com/rudderlabs/rudder-server/issues/2999)) ([63dc940](https://github.com/rudderlabs/rudder-server/commit/63dc9402b3e263eeb97c62e8902a0d68718b9556))
* kafka over ssh ([#3007](https://github.com/rudderlabs/rudder-server/issues/3007)) ([99262c3](https://github.com/rudderlabs/rudder-server/commit/99262c3736d5ab3b03e5b0ad7c582d73e168f7a7))
* **warehouse:** added duplicates stats for snowflake ([#3097](https://github.com/rudderlabs/rudder-server/issues/3097)) ([0eeaeb5](https://github.com/rudderlabs/rudder-server/commit/0eeaeb5287d0481427df7bfbb13bdbc1538ed87a))
* **warehouse:** snowflake roles support. ([#3031](https://github.com/rudderlabs/rudder-server/issues/3031)) ([98a413c](https://github.com/rudderlabs/rudder-server/commit/98a413c5df1e3011b2c774d3ea4d9054eab44a72))
* **warehouse:** temp table support for postgres ([#2964](https://github.com/rudderlabs/rudder-server/issues/2964)) ([9a80f45](https://github.com/rudderlabs/rudder-server/commit/9a80f459f5289df3d99d25fc7b09ed1804bd6522))


### Bug Fixes

* enabled data race ([#3041](https://github.com/rudderlabs/rudder-server/issues/3041)) ([7136be4](https://github.com/rudderlabs/rudder-server/commit/7136be40e7cf02886c0f99053ff32c0c6996e14e))
* inconsistent and leaky retry delay logic in router ([#3002](https://github.com/rudderlabs/rudder-server/issues/3002)) ([20c8644](https://github.com/rudderlabs/rudder-server/commit/20c8644298e2d4cc3338b8aa5d2f7d9cd717ba62))
* kafka create topic ([#3102](https://github.com/rudderlabs/rudder-server/issues/3102)) ([10ccbf3](https://github.com/rudderlabs/rudder-server/commit/10ccbf332ed661a501a47afe6f7687d78fc05cff))
* limiter deadlock while trying to notify a dynamic priority item ([#3056](https://github.com/rudderlabs/rudder-server/issues/3056)) ([ade2e4d](https://github.com/rudderlabs/rudder-server/commit/ade2e4d456ec42262b037ee3839f1823561d2bee))
* minio error while creating bucket if already exists ([#3109](https://github.com/rudderlabs/rudder-server/issues/3109)) ([2abecaa](https://github.com/rudderlabs/rudder-server/commit/2abecaa6020d033e2ac8dd0a57c6badeb40e57bc))
* payload limiter gauge reports invalid value type ([#3048](https://github.com/rudderlabs/rudder-server/issues/3048)) ([828f70d](https://github.com/rudderlabs/rudder-server/commit/828f70d271832ff56a463d9618c9a02dd1f408c7))
* pending events all ([#3075](https://github.com/rudderlabs/rudder-server/issues/3075)) ([1d9f63b](https://github.com/rudderlabs/rudder-server/commit/1d9f63b3df72a038a6b1f4f5d402a04ab00befa5))
* **router:** retry backoff causing out-of-order job processing ([#3098](https://github.com/rudderlabs/rudder-server/issues/3098)) ([eda4525](https://github.com/rudderlabs/rudder-server/commit/eda4525edaa6f3af6ae05bd41a11ddb6d94ab202))
* user/anonymous id read at gateway ([#3051](https://github.com/rudderlabs/rudder-server/issues/3051)) ([828f70d](https://github.com/rudderlabs/rudder-server/commit/828f70d271832ff56a463d9618c9a02dd1f408c7))
* **warehouse:** added support for filtering on the uploads and calculating aborted events for task_run_id ([#2975](https://github.com/rudderlabs/rudder-server/issues/2975)) ([8ab58b8](https://github.com/rudderlabs/rudder-server/commit/8ab58b80914a602d786e9fb37747770f97f325f0))
* **warehouse:** grouping uploads for processing pickup ([#3039](https://github.com/rudderlabs/rudder-server/issues/3039)) ([4832630](https://github.com/rudderlabs/rudder-server/commit/4832630e58db4aeaaaf5c65c634247ad5da8e12a))
* **warehouse:** infinites retries ([#3050](https://github.com/rudderlabs/rudder-server/issues/3050)) ([d3320fa](https://github.com/rudderlabs/rudder-server/commit/d3320fa6f407d65368cbbf32278fcff5927aa7f9))
* **warehouse:** snowflake default timestamp to timestamp with time zone ([#3100](https://github.com/rudderlabs/rudder-server/issues/3100)) ([cef4a18](https://github.com/rudderlabs/rudder-server/commit/cef4a18578332a16455cde4127731c6ea0bf7ba7))
* **warehouse:** snowflakes user identifies table getting skipped ([#3113](https://github.com/rudderlabs/rudder-server/issues/3113)) ([dd626b3](https://github.com/rudderlabs/rudder-server/commit/dd626b310fe0e90c1a01eb811ddf4cacc8d2900f))


### Miscellaneous

* abort job after 5 attempts at deletion-worker ([#3012](https://github.com/rudderlabs/rudder-server/issues/3012)) ([ed83eaa](https://github.com/rudderlabs/rudder-server/commit/ed83eaac2f56a7825a7ddd0e830bab0f21b13713))
* add live events stats ([#2930](https://github.com/rudderlabs/rudder-server/issues/2930)) ([7ca1b0b](https://github.com/rudderlabs/rudder-server/commit/7ca1b0bb03bbb8499d87bcc84b7c1919f9ac69f7))
* add transformations challenge announcement ([#3072](https://github.com/rudderlabs/rudder-server/issues/3072)) ([f128b93](https://github.com/rudderlabs/rudder-server/commit/f128b931047dfb1bef0ec50d32994ab3a3028f3f))
* badgerDB improvements for debugger ([#3101](https://github.com/rudderlabs/rudder-server/issues/3101)) ([0c525d0](https://github.com/rudderlabs/rudder-server/commit/0c525d0ba9ef85decfeba3b5be5aba6a2d2dd446))
* debugger's badgerdb cache optimisations ([#3042](https://github.com/rudderlabs/rudder-server/issues/3042)) ([e6e9933](https://github.com/rudderlabs/rudder-server/commit/e6e99337b218f844bb893371246b54a3b7f710b8))
* **deps:** bump github.com/minio/minio-go/v7 from 7.0.48 to 7.0.49 ([#3018](https://github.com/rudderlabs/rudder-server/issues/3018)) ([f4ea7b3](https://github.com/rudderlabs/rudder-server/commit/f4ea7b31c0d9b8da1b8f0f71e14d10c390ae3ae2))
* **deps:** bump github.com/onsi/ginkgo/v2 from 2.1.6 to 2.9.0 ([#3068](https://github.com/rudderlabs/rudder-server/issues/3068)) ([6bdbb7a](https://github.com/rudderlabs/rudder-server/commit/6bdbb7aa3d79d06bce27a230d32ee4af2bc05b89))
* **deps:** bump github.com/prometheus/common from 0.37.0 to 0.41.0 ([#3062](https://github.com/rudderlabs/rudder-server/issues/3062)) ([bb04a8b](https://github.com/rudderlabs/rudder-server/commit/bb04a8b21af714ed7ed03d4769db6fa92b781b67))
* **deps:** bump github.com/urfave/cli/v2 from 2.20.3 to 2.25.0 ([#3067](https://github.com/rudderlabs/rudder-server/issues/3067)) ([6b429b7](https://github.com/rudderlabs/rudder-server/commit/6b429b7baa9795668960b07b2a73e56cad8fb7f9))
* **deps:** bump go.uber.org/goleak from 1.2.0 to 1.2.1 ([#3017](https://github.com/rudderlabs/rudder-server/issues/3017)) ([2eb92ca](https://github.com/rudderlabs/rudder-server/commit/2eb92ca6d89738b33830e4d31dbcb82baf31744a))
* don't include prereleases in docker latest tag ([#3006](https://github.com/rudderlabs/rudder-server/issues/3006)) ([20c8644](https://github.com/rudderlabs/rudder-server/commit/20c8644298e2d4cc3338b8aa5d2f7d9cd717ba62))
* enable pipeline level sync frequency ([#3094](https://github.com/rudderlabs/rudder-server/issues/3094)) ([ea3bbd5](https://github.com/rudderlabs/rudder-server/commit/ea3bbd502d7ed5f6f9be0e08e1a9af389589831a))
* fix namespace bug ([#3110](https://github.com/rudderlabs/rudder-server/issues/3110)) ([7b6fa35](https://github.com/rudderlabs/rudder-server/commit/7b6fa35cd688374ed64150e511704107294a8703))
* improve regulation-worker status capture ([#2837](https://github.com/rudderlabs/rudder-server/issues/2837)) ([6f1d07d](https://github.com/rudderlabs/rudder-server/commit/6f1d07df234a2a2c32cf0ecaac465a08ddfca2bc))
* increase parallel loads ([#3073](https://github.com/rudderlabs/rudder-server/issues/3073)) ([7dcc756](https://github.com/rudderlabs/rudder-server/commit/7dcc756f7fc39a7b66a69f0df42feb3957ba821c))
* **jobsdb:** omit workspaceId tag when it doesn't correspond to an actual workspace ([#3057](https://github.com/rudderlabs/rudder-server/issues/3057)) ([f936260](https://github.com/rudderlabs/rudder-server/commit/f936260589a1058025ca67ea5dda6f7425e25157))
* migrate stats to otel ([#2989](https://github.com/rudderlabs/rudder-server/issues/2989)) ([a4243de](https://github.com/rudderlabs/rudder-server/commit/a4243de1d52dff56e2e1619b00d4ba9a6291f560))
* perform rss/wss-aware cgroups memory usage calculation ([#3052](https://github.com/rudderlabs/rudder-server/issues/3052)) ([1b6af85](https://github.com/rudderlabs/rudder-server/commit/1b6af85e6410184d1f84fd57c6a76f7e30a5c97f))
* prefer using lo.BufferWithTimeout ([#2998](https://github.com/rudderlabs/rudder-server/issues/2998)) ([20c8644](https://github.com/rudderlabs/rudder-server/commit/20c8644298e2d4cc3338b8aa5d2f7d9cd717ba62))
* reduce parquet file size datalake ([#3035](https://github.com/rudderlabs/rudder-server/issues/3035)) ([4cb5907](https://github.com/rudderlabs/rudder-server/commit/4cb59075ab6430a3b4f898bb349e343d40d85944))
* remove workerID tag ([#3055](https://github.com/rudderlabs/rudder-server/issues/3055)) ([b732919](https://github.com/rudderlabs/rudder-server/commit/b7329199fc9e1db4097c6d21376deec8effb2310))
* upgrade all dependencies ([#2996](https://github.com/rudderlabs/rudder-server/issues/2996)) ([20c8644](https://github.com/rudderlabs/rudder-server/commit/20c8644298e2d4cc3338b8aa5d2f7d9cd717ba62))
* use gcra rate limiter gateway ([#3086](https://github.com/rudderlabs/rudder-server/issues/3086)) ([61d9275](https://github.com/rudderlabs/rudder-server/commit/61d927500b8262e06d92d08c24bb2310ca4b3cef))
* use official bitnami images for arm64 ([#3047](https://github.com/rudderlabs/rudder-server/issues/3047)) ([3aeb4f6](https://github.com/rudderlabs/rudder-server/commit/3aeb4f60139b99938476ecbdb1b786caf1f7c41c))
* use token on protoc setup to avoid rate-limit ([#3083](https://github.com/rudderlabs/rudder-server/issues/3083)) ([0f89b26](https://github.com/rudderlabs/rudder-server/commit/0f89b265f524b04f9f0445e3502b02ac25420ccc))
* use upload_id for staging files ([#3066](https://github.com/rudderlabs/rudder-server/issues/3066)) ([3ec2433](https://github.com/rudderlabs/rudder-server/commit/3ec2433b671428a7f5504af8e9cb85b2f4373c51))
* **warehouse:** added support for observability for loading tables and made dedup optional for Redshift ([#3037](https://github.com/rudderlabs/rudder-server/issues/3037)) ([63fd288](https://github.com/rudderlabs/rudder-server/commit/63fd28852af9278ebaa7e9c55ee59a1449c139f1))
* **warehouse:** added warehouse handling for s3 with glue and other improvements ([#2940](https://github.com/rudderlabs/rudder-server/issues/2940)) ([3495797](https://github.com/rudderlabs/rudder-server/commit/34957976512f658f5165d296671ee4adfc24d321))
* **warehouse:** additional error mappings ([#2994](https://github.com/rudderlabs/rudder-server/issues/2994)) ([20c8644](https://github.com/rudderlabs/rudder-server/commit/20c8644298e2d4cc3338b8aa5d2f7d9cd717ba62))
* **warehouse:** allow empty properties schema for event models ([#3095](https://github.com/rudderlabs/rudder-server/issues/3095)) ([b9deb4a](https://github.com/rudderlabs/rudder-server/commit/b9deb4abe620ca80bf64ce5b2b0b278d4e36d654))
* **warehouse:** default warehouse priority set to 100 ([#3026](https://github.com/rudderlabs/rudder-server/issues/3026)) ([20c8644](https://github.com/rudderlabs/rudder-server/commit/20c8644298e2d4cc3338b8aa5d2f7d9cd717ba62))
* **warehouse:** encoding package with readers, loaders, writers ([#3077](https://github.com/rudderlabs/rudder-server/issues/3077)) ([06c0a71](https://github.com/rudderlabs/rudder-server/commit/06c0a7179ff1f65a72ab6e518aaa3487c21ce9a5))
* **warehouse:** naming conventions ([#3076](https://github.com/rudderlabs/rudder-server/issues/3076)) ([f2e99c7](https://github.com/rudderlabs/rudder-server/commit/f2e99c7f4b56e1d595722133fc479df505e96029))
* **warehouse:** use first_event_at while pickup for warehouse processing jobs ([#3036](https://github.com/rudderlabs/rudder-server/issues/3036)) ([7aeed3b](https://github.com/rudderlabs/rudder-server/commit/7aeed3bfcf9f3679eabfb9f6689f49ba04c62ad9))
* **warehouse:** warehouse integration tests improvements ([#3059](https://github.com/rudderlabs/rudder-server/issues/3059)) ([e57362e](https://github.com/rudderlabs/rudder-server/commit/e57362e514a2731a7f9419467fc626efdc3d316f))

## [1.6.3](https://github.com/rudderlabs/rudder-server/compare/v1.6.2...v1.6.3) (2023-03-01)


### Bug Fixes

* limiter deadlock while trying to notify a dynamic priority item ([#3056](https://github.com/rudderlabs/rudder-server/issues/3056)) ([5f967dc](https://github.com/rudderlabs/rudder-server/commit/5f967dc77a2e14338e8a7a79e60dd705cb2bc213))

## [1.6.2](https://github.com/rudderlabs/rudder-server/compare/v1.6.1...v1.6.2) (2023-02-28)


### Bug Fixes

* payload limiter gauge reports invalid value type ([#3048](https://github.com/rudderlabs/rudder-server/issues/3048)) ([5605abc](https://github.com/rudderlabs/rudder-server/commit/5605abcc1bbfe43c0a9baaae9ebf66d616664897))
* user/anonymous id read at gateway ([#3051](https://github.com/rudderlabs/rudder-server/issues/3051)) ([b87cc25](https://github.com/rudderlabs/rudder-server/commit/b87cc25ad79c7b70d3a102f949b99f71c9f58c37))

## [1.6.1](https://github.com/rudderlabs/rudder-server/compare/v1.6.0...v1.6.1) (2023-02-28)


### Miscellaneous

* debugger's badgerdb cache optimisations ([#3042](https://github.com/rudderlabs/rudder-server/issues/3042)) ([34602c3](https://github.com/rudderlabs/rudder-server/commit/34602c34924f2f007874009f6fdc69bbfb1fae44))

## [1.6.0](https://github.com/rudderlabs/rudder-server/compare/v1.5.0...v1.6.0) (2023-02-23)


### Features

* adaptive payload size limits ([#2949](https://github.com/rudderlabs/rudder-server/issues/2949)) ([fbfd845](https://github.com/rudderlabs/rudder-server/commit/fbfd845c68f8a131fd031e7bead17b40bdeeec00))
* add webhook source error logging ([#2958](https://github.com/rudderlabs/rudder-server/issues/2958)) ([042d9b3](https://github.com/rudderlabs/rudder-server/commit/042d9b3285edfc97ed3bc1da02ceb01aff22b2c3))
* filter events based on destination consent management rules ([#2973](https://github.com/rudderlabs/rudder-server/issues/2973)) ([47a12bd](https://github.com/rudderlabs/rudder-server/commit/47a12bd3a270d76da8e2509bd59746ddd078a04d))
* introduce upload id to associate staging files to uploads ([#2908](https://github.com/rudderlabs/rudder-server/issues/2908)) ([d127a82](https://github.com/rudderlabs/rudder-server/commit/d127a82b04452777a070c5bc8b93c834c0ae99b6))
* **processor:** add support for workspace-level isolation ([#2891](https://github.com/rudderlabs/rudder-server/issues/2891)) ([e8dfff3](https://github.com/rudderlabs/rudder-server/commit/e8dfff308c80e763c405b221c55890770a8e485f))
* **warehouse:** added use rudder storage option to deltalake ([#2929](https://github.com/rudderlabs/rudder-server/issues/2929)) ([6885ba1](https://github.com/rudderlabs/rudder-server/commit/6885ba1ec22e8a40b0161f42c51d8291ab0768ec))
* **warehouse:** clickhouse s3 table engine for load tables ([#2739](https://github.com/rudderlabs/rudder-server/issues/2739)) ([074e789](https://github.com/rudderlabs/rudder-server/commit/074e7897fbc0f6a43e8f5b1cddb14f2bd544ea32))
* **warehouse:** databricks unity catalog ([#2878](https://github.com/rudderlabs/rudder-server/issues/2878)) ([074e789](https://github.com/rudderlabs/rudder-server/commit/074e7897fbc0f6a43e8f5b1cddb14f2bd544ea32))
* **warehouse:** error tagging ([#2956](https://github.com/rudderlabs/rudder-server/issues/2956)) ([3131b96](https://github.com/rudderlabs/rudder-server/commit/3131b96c284840939bc9fe9ed7e0e48f5df0a9fa))
* **warehouse:** glue partitions ([#2899](https://github.com/rudderlabs/rudder-server/issues/2899)) ([9a928d4](https://github.com/rudderlabs/rudder-server/commit/9a928d46009c86d2390d5415981edfbdf37ef19f))


### Bug Fixes

* adding throttling stats in router ([#2923](https://github.com/rudderlabs/rudder-server/issues/2923)) ([61109e2](https://github.com/rudderlabs/rudder-server/commit/61109e2b99ae43e066b8c1a1041ec7f04fc007d2))
* adding throttling stats in router ([#2923](https://github.com/rudderlabs/rudder-server/issues/2923)) ([5a36692](https://github.com/rudderlabs/rudder-server/commit/5a366926ecbcad2a02e9a86c04ddd2497f3e7e41))
* create index concurrently cannot run inside a transaction block ([#3008](https://github.com/rudderlabs/rudder-server/issues/3008)) ([a9f0192](https://github.com/rudderlabs/rudder-server/commit/a9f01922cf33962c5d9e040be67fbf0fe846ca14))
* handle NULL on upload timings ([#2967](https://github.com/rudderlabs/rudder-server/issues/2967)) ([58381db](https://github.com/rudderlabs/rudder-server/commit/58381dbc49eacdfde7b35fcb1a49d26200a2a94e))
* job ordering inconsistencies with router destination isolation ([#3030](https://github.com/rudderlabs/rudder-server/issues/3030)) ([a77c382](https://github.com/rudderlabs/rudder-server/commit/a77c382c953a3dfa74e83d8939be65cb68919db0))
* limit entire transformationStatus struct when caching them ([#2928](https://github.com/rudderlabs/rudder-server/issues/2928)) ([2283aef](https://github.com/rudderlabs/rudder-server/commit/2283aefadcbb3ac7596d2e027ee67075f44ff04e))
* move recovery from scheduler to upload ([#2959](https://github.com/rudderlabs/rudder-server/issues/2959)) ([df7a491](https://github.com/rudderlabs/rudder-server/commit/df7a4918fa9ee6e221a6f8b9a557ca124ac9d4c8))
* processor read of dest consent categories ([#3028](https://github.com/rudderlabs/rudder-server/issues/3028)) ([c83582c](https://github.com/rudderlabs/rudder-server/commit/c83582ccf9cd19724e092270281b9743a8d17f19))
* **router:** wrong job order keys used in batching job order logic ([#3019](https://github.com/rudderlabs/rudder-server/issues/3019)) ([e9314cf](https://github.com/rudderlabs/rudder-server/commit/e9314cfeb9d49375a7dbb3076905cff7914f6753))
* suppression syncer using wrong credentials in multi-tenant mode ([#2936](https://github.com/rudderlabs/rudder-server/issues/2936)) ([0eb3abb](https://github.com/rudderlabs/rudder-server/commit/0eb3abbc6abf2e0ae4abfec489a84395a01a2581))
* upload missing metric ([#2947](https://github.com/rudderlabs/rudder-server/issues/2947)) ([b1fc5ee](https://github.com/rudderlabs/rudder-server/commit/b1fc5eec439f70b7f53a74220cc37782b2bb0dae))
* **warehouse:** added check for nil warehouse manager during error mapping ([#2981](https://github.com/rudderlabs/rudder-server/issues/2981)) ([a258f74](https://github.com/rudderlabs/rudder-server/commit/a258f7412f589b3010265ac3fa45857112954ece))
* **warehouse:** consolidaiton for merged schema to give preference for text datatype ([#2983](https://github.com/rudderlabs/rudder-server/issues/2983)) ([b262f1d](https://github.com/rudderlabs/rudder-server/commit/b262f1d2356b94ceee4eae64401aa022931d411a))
* **warehouse:** deltalake client crashing when failing on connectionstep ([#2961](https://github.com/rudderlabs/rudder-server/issues/2961)) ([3373144](https://github.com/rudderlabs/rudder-server/commit/337314489329ae5fd1d82d7c2cb40ddd7f12208b))
* **warehouse:** fix db migration to add upload_id to wh_staging_files… ([#2948](https://github.com/rudderlabs/rudder-server/issues/2948)) ([7fa1c9e](https://github.com/rudderlabs/rudder-server/commit/7fa1c9ef9168f17322d85b92b105bf7cd15efd0b))
* **warehouse:** fix upload error and add additional logs ([#2972](https://github.com/rudderlabs/rudder-server/issues/2972)) ([d1d2338](https://github.com/rudderlabs/rudder-server/commit/d1d2338811eec9ce2af7ad871e5a08f61215068b))
* **warehouse:** redshift dedup window ([#3013](https://github.com/rudderlabs/rudder-server/issues/3013)) ([1dbe505](https://github.com/rudderlabs/rudder-server/commit/1dbe5055aff174d865760aa917dae8aa4b8b7b50))
* **warehouse:** skipping deprecated columns ([#3000](https://github.com/rudderlabs/rudder-server/issues/3000)) ([82a35d6](https://github.com/rudderlabs/rudder-server/commit/82a35d654f0396385b601e6f99205b92638b0de3))
* **warehouse:** use single protocol source category while doing dedup for new record ([#2937](https://github.com/rudderlabs/rudder-server/issues/2937)) ([c46ba75](https://github.com/rudderlabs/rudder-server/commit/c46ba75385d1d8f4a1e00a477a670b4c14da549c))
* **warehouse:** warehouse successful upload exists ([#2931](https://github.com/rudderlabs/rudder-server/issues/2931)) ([c46ba75](https://github.com/rudderlabs/rudder-server/commit/c46ba75385d1d8f4a1e00a477a670b4c14da549c))
* **warehouse:** warehouse validations fixed to lookup secrets using sshKeyId ([#2950](https://github.com/rudderlabs/rudder-server/issues/2950)) ([017d8ba](https://github.com/rudderlabs/rudder-server/commit/017d8ba028bbfc108bf65e9e612a95160aeffc7c))


### Miscellaneous

* add workspace id in wh_async_jobs table ([#2848](https://github.com/rudderlabs/rudder-server/issues/2848)) ([074e789](https://github.com/rudderlabs/rudder-server/commit/074e7897fbc0f6a43e8f5b1cddb14f2bd544ea32))
* capture cgroup-aware memory stats ([#2945](https://github.com/rudderlabs/rudder-server/issues/2945)) ([4e6cf3b](https://github.com/rudderlabs/rudder-server/commit/4e6cf3b9683a1fa643a9304a4c8c344b33e40690))
* decouple loadfile logic and repo ([#2753](https://github.com/rudderlabs/rudder-server/issues/2753)) ([074e789](https://github.com/rudderlabs/rudder-server/commit/074e7897fbc0f6a43e8f5b1cddb14f2bd544ea32))
* dedup destination metadata in router based on job id ([#2982](https://github.com/rudderlabs/rudder-server/issues/2982)) ([dfc2273](https://github.com/rudderlabs/rudder-server/commit/dfc227302b23bf8ceb3cdc72601f1bbd94435178))
* **deps:** bump github.com/gofrs/uuid from 4.2.0+incompatible to 4.4.0+incompatible ([#2906](https://github.com/rudderlabs/rudder-server/issues/2906)) ([e8ecf32](https://github.com/rudderlabs/rudder-server/commit/e8ecf325f6d7a91e32c166d8fb4a92a0c4179350))
* **deps:** bump github.com/samber/lo from 1.35.0 to 1.37.0 ([#2913](https://github.com/rudderlabs/rudder-server/issues/2913)) ([6718048](https://github.com/rudderlabs/rudder-server/commit/6718048682a080e6249fdbb2ad416370ad615deb))
* drop column only if exists ([#2979](https://github.com/rudderlabs/rudder-server/issues/2979)) ([03e7390](https://github.com/rudderlabs/rudder-server/commit/03e73906991d7ee7fe15cfaf7858415a4a89811c))
* enhance data sent to reporting ([#2914](https://github.com/rudderlabs/rudder-server/issues/2914)) ([c58100c](https://github.com/rudderlabs/rudder-server/commit/c58100c8b3f1abd7cf78f6397e130c4a4b99697e))
* introduce stat for skip upload syncs ([#2938](https://github.com/rudderlabs/rudder-server/issues/2938)) ([b1fc5ee](https://github.com/rudderlabs/rudder-server/commit/b1fc5eec439f70b7f53a74220cc37782b2bb0dae))
* **jobsdb:** support query filtering by workspaceID ([#2911](https://github.com/rudderlabs/rudder-server/issues/2911)) ([d049f2b](https://github.com/rudderlabs/rudder-server/commit/d049f2b20806f56bdda747e6fdeb6bc04f7eb339))
* make GC discard ratio configurable ([#3023](https://github.com/rudderlabs/rudder-server/issues/3023)) ([0801818](https://github.com/rudderlabs/rudder-server/commit/0801818c810745a7886ec20fa3d5b2be7db21c2e))
* **processor:** stop using global variables ([#2881](https://github.com/rudderlabs/rudder-server/issues/2881)) ([074e789](https://github.com/rudderlabs/rudder-server/commit/074e7897fbc0f6a43e8f5b1cddb14f2bd544ea32))
* protect measurement & tag names from empty strings ([#2946](https://github.com/rudderlabs/rudder-server/issues/2946)) ([f20a6f3](https://github.com/rudderlabs/rudder-server/commit/f20a6f3bf758de6226f16e230318a27fd2ee7b86))
* refactored gateway marshalling ([#2915](https://github.com/rudderlabs/rudder-server/issues/2915)) ([2625f1a](https://github.com/rudderlabs/rudder-server/commit/2625f1ad2d1e036f6fd1d159810fdf1c84e4b799))
* remove gorate throttling algorithm ([#2918](https://github.com/rudderlabs/rudder-server/issues/2918)) ([772187a](https://github.com/rudderlabs/rudder-server/commit/772187ad336d99a517540a33e51770a10f3b9f1c))
* remove reports down migrations ([#2920](https://github.com/rudderlabs/rudder-server/issues/2920)) ([2fa72d6](https://github.com/rudderlabs/rudder-server/commit/2fa72d62995b2ba92cf683fba4388afd707fcb4a))
* replace readme v1 announcement header ([#2893](https://github.com/rudderlabs/rudder-server/issues/2893)) ([074e789](https://github.com/rudderlabs/rudder-server/commit/074e7897fbc0f6a43e8f5b1cddb14f2bd544ea32))
* staging files to uploads ([#2863](https://github.com/rudderlabs/rudder-server/issues/2863)) ([692f55c](https://github.com/rudderlabs/rudder-server/commit/692f55c41e6ce84edbdbc64ac078eb36d15b49ab))
* tunable badgerDB config params ([#3027](https://github.com/rudderlabs/rudder-server/issues/3027)) ([0742fd7](https://github.com/rudderlabs/rudder-server/commit/0742fd753d401c8c73337bd11643340cce9b5ea1))
* use a partition lock when updating badger live events cache ([#2902](https://github.com/rudderlabs/rudder-server/issues/2902)) ([a4d1a71](https://github.com/rudderlabs/rudder-server/commit/a4d1a714db24dfabeb35948e95d1e2aba9bf8de5))
* use badgerdb for live events cache ([#2833](https://github.com/rudderlabs/rudder-server/issues/2833)) ([074e789](https://github.com/rudderlabs/rudder-server/commit/074e7897fbc0f6a43e8f5b1cddb14f2bd544ea32))
* use gauge for capturing pending events ([#2960](https://github.com/rudderlabs/rudder-server/issues/2960)) ([169ab96](https://github.com/rudderlabs/rudder-server/commit/169ab96cebe7656c2d8f1f0585deacf1007cd48b))
* **warehouse:** alter handling for redshift ([#2888](https://github.com/rudderlabs/rudder-server/issues/2888)) ([e1918c1](https://github.com/rudderlabs/rudder-server/commit/e1918c103fe3b41353054684d94ae5e568c0bc07))
* **warehouse:** filemanager nil fix for validations ([#2986](https://github.com/rudderlabs/rudder-server/issues/2986)) ([306d55b](https://github.com/rudderlabs/rudder-server/commit/306d55befcde12bba07b6b2ab7755b127713575a))
* **warehouse:** log improvements for total count in warehouse integrations ([#2976](https://github.com/rudderlabs/rudder-server/issues/2976)) ([994c89b](https://github.com/rudderlabs/rudder-server/commit/994c89b71623fd17140f60797655c40900e3d80b))
* **warehouse:** move warehouse destinations to integrations package ([#2885](https://github.com/rudderlabs/rudder-server/issues/2885)) ([074e789](https://github.com/rudderlabs/rudder-server/commit/074e7897fbc0f6a43e8f5b1cddb14f2bd544ea32))
* **warehouse:** remove unused stats from deltalake integration ([#2977](https://github.com/rudderlabs/rudder-server/issues/2977)) ([d8639ee](https://github.com/rudderlabs/rudder-server/commit/d8639eede967b91d4a34497f3a83349b088d49b8))
* **warehouse:** use warn while getting total count in warehouse ([#2944](https://github.com/rudderlabs/rudder-server/issues/2944)) ([4f225f5](https://github.com/rudderlabs/rudder-server/commit/4f225f5bae61e8d556f39a104045b6d5872753f5))
* warmup gcra algorithms in throttling test ([#2909](https://github.com/rudderlabs/rudder-server/issues/2909)) ([2754027](https://github.com/rudderlabs/rudder-server/commit/27540272b5d5cee6a569dcb091cb755d91bc2594))

## [1.5.5](https://github.com/rudderlabs/rudder-server/compare/v1.5.4...v1.5.5) (2023-02-07)


### Bug Fixes

* upload missing metric ([#2947](https://github.com/rudderlabs/rudder-server/issues/2947)) ([cbb4b1a](https://github.com/rudderlabs/rudder-server/commit/cbb4b1a046a1a9d68ca8131ac1e56bbd65c6b726))

## [1.5.4](https://github.com/rudderlabs/rudder-server/compare/v1.5.3...v1.5.4) (2023-02-06)


### Miscellaneous

* introduce stat for skip upload syncs ([#2938](https://github.com/rudderlabs/rudder-server/issues/2938)) ([9ac5006](https://github.com/rudderlabs/rudder-server/commit/9ac5006831f8711a3d5d6af7a4c0f881d3940324))

## [1.5.3](https://github.com/rudderlabs/rudder-server/compare/v1.5.2...v1.5.3) (2023-02-03)


### Bug Fixes

* **warehouse:** use single protocol source category while doing dedup for new record ([#2937](https://github.com/rudderlabs/rudder-server/issues/2937)) ([8087e46](https://github.com/rudderlabs/rudder-server/commit/8087e46c5dd430075e878ca55df065ff04e6daea))
* **warehouse:** warehouse successful upload exists ([#2931](https://github.com/rudderlabs/rudder-server/issues/2931)) ([bcb2bb2](https://github.com/rudderlabs/rudder-server/commit/bcb2bb2a76cc479110dae22d28a1acef6977a1b6))

## [1.5.2](https://github.com/rudderlabs/rudder-server/compare/v1.5.1...v1.5.2) (2023-02-02)


### Bug Fixes

* runtime error: slice bounds out of range [:-1] ([#2932](https://github.com/rudderlabs/rudder-server/issues/2932)) ([07dd59e](https://github.com/rudderlabs/rudder-server/commit/07dd59e1769578eb6fc2cc8f72015819b3f3e705))

## [1.5.1](https://github.com/rudderlabs/rudder-server/compare/v1.5.0...v1.5.1) (2023-02-01)


### Bug Fixes

* adding throttling stats in router ([#2923](https://github.com/rudderlabs/rudder-server/issues/2923)) ([6de8862](https://github.com/rudderlabs/rudder-server/commit/6de88627060376dd7544f027a8f46c98fcfe8ef3))

## [1.5.0](https://github.com/rudderlabs/rudder-server/compare/v1.4.5...v1.5.0) (2023-01-24)


### Features

* add `total_bytes` field in staging file model ([#2853](https://github.com/rudderlabs/rudder-server/issues/2853)) ([cc74fcb](https://github.com/rudderlabs/rudder-server/commit/cc74fcbc1182101453aebddb0d58210053574160))
* added MT support for regulation worker ([#2831](https://github.com/rudderlabs/rudder-server/issues/2831)) ([f1d3d03](https://github.com/rudderlabs/rudder-server/commit/f1d3d033a00f65533528167601ddc3e6cf59b7c6))
* changes to make rudder-scheduler work with HA gateway ([#2823](https://github.com/rudderlabs/rudder-server/issues/2823)) ([04a8559](https://github.com/rudderlabs/rudder-server/commit/04a8559124e1d9cdaa145eddb3a70c1dbabd9122))
* controlplane client support for destination history ([#2747](https://github.com/rudderlabs/rudder-server/issues/2747)) ([736a70b](https://github.com/rudderlabs/rudder-server/commit/736a70bfc27eb79fe5f9375c7c25edbec24ad5ae))
* distributed throttling ([#2606](https://github.com/rudderlabs/rudder-server/issues/2606)) ([736a70b](https://github.com/rudderlabs/rudder-server/commit/736a70bfc27eb79fe5f9375c7c25edbec24ad5ae))
* **warehouse:** added support for workspaceID's configuration ([#2760](https://github.com/rudderlabs/rudder-server/issues/2760)) ([736a70b](https://github.com/rudderlabs/rudder-server/commit/736a70bfc27eb79fe5f9375c7c25edbec24ad5ae))
* **warehouse:** implement ssh tunnelling ([#2804](https://github.com/rudderlabs/rudder-server/issues/2804)) ([1cbb1e7](https://github.com/rudderlabs/rudder-server/commit/1cbb1e75297737bcf4ce3409892e75b8c8958f12))
* **warehouse:** upload job processing metrics ([#2780](https://github.com/rudderlabs/rudder-server/issues/2780)) ([736a70b](https://github.com/rudderlabs/rudder-server/commit/736a70bfc27eb79fe5f9375c7c25edbec24ad5ae))


### Bug Fixes

* degraded workspace ids should be excluded by upload job allocator ([#2773](https://github.com/rudderlabs/rudder-server/issues/2773)) ([736a70b](https://github.com/rudderlabs/rudder-server/commit/736a70bfc27eb79fe5f9375c7c25edbec24ad5ae))
* **destination:** add proper stats for rt/batch transformation & proxy ([#2855](https://github.com/rudderlabs/rudder-server/issues/2855)) ([b7aa800](https://github.com/rudderlabs/rudder-server/commit/b7aa80003e237ddda370dff125898d4ac52ea820))
* failing executing jobs(except gateway) instead of deleting them ([#2736](https://github.com/rudderlabs/rudder-server/issues/2736)) ([736a70b](https://github.com/rudderlabs/rudder-server/commit/736a70bfc27eb79fe5f9375c7c25edbec24ad5ae))
* **processor:** wrong event filter in count stat captured ([#2889](https://github.com/rudderlabs/rudder-server/issues/2889)) ([a8a92c6](https://github.com/rudderlabs/rudder-server/commit/a8a92c6d00d2240dad6d6bd307352aee2fea29b4))
* regulation-worker panics during startup ([#2877](https://github.com/rudderlabs/rudder-server/issues/2877)) ([9ad84be](https://github.com/rudderlabs/rudder-server/commit/9ad84bedfad0d5af5b1ba4f78afd435798fb5501))
* shallow copy config in processor ([#2856](https://github.com/rudderlabs/rudder-server/issues/2856)) ([b7aa800](https://github.com/rudderlabs/rudder-server/commit/b7aa80003e237ddda370dff125898d4ac52ea820))
* stash reporting back less error jobs after store ([#2882](https://github.com/rudderlabs/rudder-server/issues/2882)) ([5b8f5c0](https://github.com/rudderlabs/rudder-server/commit/5b8f5c07f98e4a6f51220c95324ff126f5d8bff5))
* stats.Timer#End panics with nil pointer ([#2866](https://github.com/rudderlabs/rudder-server/issues/2866)) ([17c078b](https://github.com/rudderlabs/rudder-server/commit/17c078b2da4dace01cdd52650ab1636ff5d67ff2))
* unnecessary router pending event counts ([#2849](https://github.com/rudderlabs/rudder-server/issues/2849)) ([6c5d928](https://github.com/rudderlabs/rudder-server/commit/6c5d9285bf464c52db79efd616de1694030f7ec2))
* **warehouse:** added support for testing ssh tunnelling using postgres ([#2836](https://github.com/rudderlabs/rudder-server/issues/2836)) ([333310d](https://github.com/rudderlabs/rudder-server/commit/333310df51bb7e8784d3e19d11ba20ad27a24c80))
* **warehouse:** control plane client needs to be initialized for master mode ([#2826](https://github.com/rudderlabs/rudder-server/issues/2826)) ([5ad7ee7](https://github.com/rudderlabs/rudder-server/commit/5ad7ee7e4e3f8964092be68d6818e12712b6c9ea))
* **warehouse:** grcp cp-router logs ([#2766](https://github.com/rudderlabs/rudder-server/issues/2766)) ([736a70b](https://github.com/rudderlabs/rudder-server/commit/736a70bfc27eb79fe5f9375c7c25edbec24ad5ae))
* **warehouse:** include exclusion window in status tracker ([#2812](https://github.com/rudderlabs/rudder-server/issues/2812)) ([0459aff](https://github.com/rudderlabs/rudder-server/commit/0459aff6727ff39a33831074ed310ebd87002f4f))
* **warehouse:** processing available workers to be gauge stats ([#2822](https://github.com/rudderlabs/rudder-server/issues/2822)) ([dfc4b23](https://github.com/rudderlabs/rudder-server/commit/dfc4b2348347df2bb4b45a625509b319583ef166))


### Miscellaneous

* abort jobs in regulation worker for unsupported destinations ([#2821](https://github.com/rudderlabs/rudder-server/issues/2821)) ([791c235](https://github.com/rudderlabs/rudder-server/commit/791c2353c998a4807bb0dc9bcbb7464c2021d2c8))
* add logs when backup is skipped due to preferences ([#2867](https://github.com/rudderlabs/rudder-server/issues/2867)) ([1d9320d](https://github.com/rudderlabs/rudder-server/commit/1d9320d0bc2d40bea78eea8d485de90f4ea39609))
* add tags(sourceType, sdkVersion) to gateway stats ([#2896](https://github.com/rudderlabs/rudder-server/issues/2896)) ([078ee91](https://github.com/rudderlabs/rudder-server/commit/078ee91931ac5e96109a45f4ef36cac58e155b3b))
* added prefix to regulation worker stats ([#2879](https://github.com/rudderlabs/rudder-server/issues/2879)) ([bab5a85](https://github.com/rudderlabs/rudder-server/commit/bab5a859bda6850a90fa5c525df625406534e7e0))
* applying 1.4.3 and 1.4.4 hotfixes to main branch ([#2794](https://github.com/rudderlabs/rudder-server/issues/2794)) ([736a70b](https://github.com/rudderlabs/rudder-server/commit/736a70bfc27eb79fe5f9375c7c25edbec24ad5ae))
* close http responses in a way to allow the Transport to re-use the TCP connection ([#2718](https://github.com/rudderlabs/rudder-server/issues/2718)) ([736a70b](https://github.com/rudderlabs/rudder-server/commit/736a70bfc27eb79fe5f9375c7c25edbec24ad5ae))
* completely replace gofrs with google uuid  ([#2733](https://github.com/rudderlabs/rudder-server/issues/2733)) ([736a70b](https://github.com/rudderlabs/rudder-server/commit/736a70bfc27eb79fe5f9375c7c25edbec24ad5ae))
* **deps:** bump cloud.google.com/go/pubsub from 1.19.0 to 1.27.0 ([#2755](https://github.com/rudderlabs/rudder-server/issues/2755)) ([736a70b](https://github.com/rudderlabs/rudder-server/commit/736a70bfc27eb79fe5f9375c7c25edbec24ad5ae))
* disable batch destinations by default in regulation worker ([#2886](https://github.com/rudderlabs/rudder-server/issues/2886)) ([2767dfb](https://github.com/rudderlabs/rudder-server/commit/2767dfbe02f9f1038381260cea9676db9941e1ae))
* docs update - unlimited event copy ([#2813](https://github.com/rudderlabs/rudder-server/issues/2813)) ([7f6c834](https://github.com/rudderlabs/rudder-server/commit/7f6c8344919bd041d9e9d50cac0d441064ce9dc2))
* drop support for v1 pending events ([#2820](https://github.com/rudderlabs/rudder-server/issues/2820)) ([eadf1da](https://github.com/rudderlabs/rudder-server/commit/eadf1dae410e89d05abc806ed77f83ce6d25e1c1))
* gateway stats ([#2758](https://github.com/rudderlabs/rudder-server/issues/2758)) ([65774e2](https://github.com/rudderlabs/rudder-server/commit/65774e21c3d823935cc73f79ac16950e3ef5396c))
* handling wrapped temporary errors for Kafka destinations ([#2898](https://github.com/rudderlabs/rudder-server/issues/2898)) ([0efa116](https://github.com/rudderlabs/rudder-server/commit/0efa116859959345f588e6043a1cce74263b3670))
* introduce region in reporting url ([#2832](https://github.com/rudderlabs/rudder-server/issues/2832)) ([87a967e](https://github.com/rudderlabs/rudder-server/commit/87a967e1a734789402db70d01b9e626699d40917))
* limit live events stored in memory ([#2803](https://github.com/rudderlabs/rudder-server/issues/2803)) ([3257aac](https://github.com/rudderlabs/rudder-server/commit/3257aac27db9e1c5e35afd4d5b19def660a8258f))
* prohibit deletion of incomplete job-status stats ([#2850](https://github.com/rudderlabs/rudder-server/issues/2850)) ([ea4829a](https://github.com/rudderlabs/rudder-server/commit/ea4829ae358bb930a8898b0f3c5c1ebc4b033ac7))
* remove deepsource badge ([#2765](https://github.com/rudderlabs/rudder-server/issues/2765)) ([736a70b](https://github.com/rudderlabs/rudder-server/commit/736a70bfc27eb79fe5f9375c7c25edbec24ad5ae))
* timerStat.RecordDuration, Since instead of timerStat.Start, End ([#2870](https://github.com/rudderlabs/rudder-server/issues/2870)) ([134bb0a](https://github.com/rudderlabs/rudder-server/commit/134bb0a3e139eb9301c633333ffcd0340baf8d97))
* upgrade postgres image ([#2764](https://github.com/rudderlabs/rudder-server/issues/2764)) ([736a70b](https://github.com/rudderlabs/rudder-server/commit/736a70bfc27eb79fe5f9375c7c25edbec24ad5ae))
* use destination config from config-be than from message ([#2830](https://github.com/rudderlabs/rudder-server/issues/2830)) ([28f8750](https://github.com/rudderlabs/rudder-server/commit/28f8750e1d8a345be75fb7ef7c1eb0cd12379a2c))
* using an exponential backoff ([#2865](https://github.com/rudderlabs/rudder-server/issues/2865)) ([56f84df](https://github.com/rudderlabs/rudder-server/commit/56f84dfcb6d102c4effc59da0aae2786edfcae86))
* **warehouse:** integration test improvements ([#2685](https://github.com/rudderlabs/rudder-server/issues/2685)) ([736a70b](https://github.com/rudderlabs/rudder-server/commit/736a70bfc27eb79fe5f9375c7c25edbec24ad5ae))
* **warehouse:** use strings.builder for warehouse add columns ([#2801](https://github.com/rudderlabs/rudder-server/issues/2801)) ([736a70b](https://github.com/rudderlabs/rudder-server/commit/736a70bfc27eb79fe5f9375c7c25edbec24ad5ae))

## [1.4.6](https://github.com/rudderlabs/rudder-server/compare/v1.4.5...v1.4.6) (2023-01-10)


### Bug Fixes

* **destination:** add proper stats for rt/batch transformation & proxy ([#2855](https://github.com/rudderlabs/rudder-server/issues/2855)) ([6127684](https://github.com/rudderlabs/rudder-server/commit/6127684ff211b64cc256e33efc1d9084204e5d22))
* shallow copy config in processor ([#2856](https://github.com/rudderlabs/rudder-server/issues/2856)) ([ea3bfdc](https://github.com/rudderlabs/rudder-server/commit/ea3bfdc2e9b82ada80bae48ab32ce0c65403592a))

## [1.4.5](https://github.com/rudderlabs/rudder-server/compare/v1.4.4...v1.4.5) (2022-12-15)


### Bug Fixes

* aws session creation is failing for s3 manager when roles are used ([#2799](https://github.com/rudderlabs/rudder-server/issues/2799)) ([1534d64](https://github.com/rudderlabs/rudder-server/commit/1534d64b3d52f7d715dfc7fed113cb91ecc50708))
* **destination:** alert flag setting for router-aborted-count alert definition ([#2808](https://github.com/rudderlabs/rudder-server/issues/2808)) ([f2e9001](https://github.com/rudderlabs/rudder-server/commit/f2e900190412a1cbd6d2f19d5fca8f0411793110))
* pending events stats incremented twice during startup due to tenantstats being initialized twice ([#2798](https://github.com/rudderlabs/rudder-server/issues/2798)) ([49aa37f](https://github.com/rudderlabs/rudder-server/commit/49aa37f33b895483a88b4caee19fc71fb1a76865))


### Miscellaneous

* enable failed keys by default ([#2805](https://github.com/rudderlabs/rudder-server/issues/2805)) ([ba9832c](https://github.com/rudderlabs/rudder-server/commit/ba9832c4eb4e90f93da860209cd0ce919bc88608))
* **gateway:** add webhook failure stats ([#2811](https://github.com/rudderlabs/rudder-server/issues/2811)) ([60fc5f7](https://github.com/rudderlabs/rudder-server/commit/60fc5f7a6fe2bf00e09f76144080e48a4e6f3061))
* **gateway:** enabling source transformation alerts ([#2809](https://github.com/rudderlabs/rudder-server/issues/2809)) ([cc14e6c](https://github.com/rudderlabs/rudder-server/commit/cc14e6c634f63d30353e701aaf29a40f2929c41e))
* quote table identifier ([#2810](https://github.com/rudderlabs/rudder-server/issues/2810)) ([58f2e4c](https://github.com/rudderlabs/rudder-server/commit/58f2e4cdbf8a28c1d192bc461ab4a92515eccdeb))

## [1.4.4](https://github.com/rudderlabs/rudder-server/compare/v1.4.3...v1.4.4) (2022-12-09)


### Bug Fixes

* using a wrong datatype for pg_class.reltuples causes internal migration to fail ([#2792](https://github.com/rudderlabs/rudder-server/issues/2792)) ([006a203](https://github.com/rudderlabs/rudder-server/commit/006a203c7137471a2219ff8690e4e2dbaa11d32b))

## [1.4.3](https://github.com/rudderlabs/rudder-server/compare/v1.4.2...v1.4.3) (2022-12-08)


### Bug Fixes

* remove schema from stage file model ([#2790](https://github.com/rudderlabs/rudder-server/issues/2790)) ([2bc1f1d](https://github.com/rudderlabs/rudder-server/commit/2bc1f1d32bba10d74309a589e552b512093274f3))

## [1.4.2](https://github.com/rudderlabs/rudder-server/compare/v1.4.1...v1.4.2) (2022-12-07)


### Miscellaneous

* remove shopify autoreload ([#2784](https://github.com/rudderlabs/rudder-server/issues/2784)) ([85ba13a](https://github.com/rudderlabs/rudder-server/commit/85ba13a44ebbd318cafbc3fa4428b6150e3c6081))

## [1.4.1](https://github.com/rudderlabs/rudder-server/compare/v1.4.0...v1.4.1) (2022-12-07)


### Miscellaneous

* fail transformer timeouts ([#2779](https://github.com/rudderlabs/rudder-server/issues/2779)) ([05d8264](https://github.com/rudderlabs/rudder-server/commit/05d8264b977f66c604b67875f105624826a756f1))
* remove hacky commit hash ([cf0cfad](https://github.com/rudderlabs/rudder-server/commit/cf0cfade1aacecae5675d61c8768d2c2ed527d54))

## [1.4.0](https://github.com/rudderlabs/rudder-server/compare/v1.2.0...v1.4.0) (2022-12-05)


### Features

* add support for request payloads using gzip content-encoding ([#2741](https://github.com/rudderlabs/rudder-server/issues/2741)) ([d9b9084](https://github.com/rudderlabs/rudder-server/commit/d9b9084b77090db00097b479afeffc2247a04161))
* regulation api support for Universal Analytics ([#2632](https://github.com/rudderlabs/rudder-server/issues/2632)) ([87a5d02](https://github.com/rudderlabs/rudder-server/commit/87a5d024f3521e3720974b71c95af6bf9c403753))
* support using badgerDB as a repository for data regulation suppressions ([#2619](https://github.com/rudderlabs/rudder-server/issues/2619)) ([712b6a5](https://github.com/rudderlabs/rudder-server/commit/712b6a5ff5503a44b5129edf179056d57be53ad0))
* **warehouse:** added support for bigquery custom partition for workspaceIDs ([#2679](https://github.com/rudderlabs/rudder-server/issues/2679)) ([3bb21c9](https://github.com/rudderlabs/rudder-server/commit/3bb21c950ea9cdd4422086a449d9a796a21bd233))
* **warehouse:** added support for warehouse column count limit ([#2723](https://github.com/rudderlabs/rudder-server/issues/2723)) ([bed58c5](https://github.com/rudderlabs/rudder-server/commit/bed58c5d8927e99123b33c9832af06060dd09b34))
* **warehouse:** degraded workspace id ([#2627](https://github.com/rudderlabs/rudder-server/issues/2627)) ([3bb21c9](https://github.com/rudderlabs/rudder-server/commit/3bb21c950ea9cdd4422086a449d9a796a21bd233))


### Bug Fixes

* aws role session name ([#2712](https://github.com/rudderlabs/rudder-server/issues/2712)) ([87f57f8](https://github.com/rudderlabs/rudder-server/commit/87f57f881a6b4d8c4557c13cbde957820845eb53))
* batch router event delivery time ([#2711](https://github.com/rudderlabs/rudder-server/issues/2711)) ([3376dc9](https://github.com/rudderlabs/rudder-server/commit/3376dc906aef23b622e4db00d49945107d7432c8))
* capture router's iterator stats after iteration is complete ([#2698](https://github.com/rudderlabs/rudder-server/issues/2698)) ([5d466d3](https://github.com/rudderlabs/rudder-server/commit/5d466d394722aa6303cb7c304a0f16fc05bb528c))
* **destination:** delete users support add test-cases and better error strings ([#2744](https://github.com/rudderlabs/rudder-server/issues/2744)) ([b69c4bb](https://github.com/rudderlabs/rudder-server/commit/b69c4bbc4286904b14167cdc8b27d315fe9c6a96))
* goroutine leak in lock.AsyncLockWithCtx ([#2722](https://github.com/rudderlabs/rudder-server/issues/2722)) ([b29da14](https://github.com/rudderlabs/rudder-server/commit/b29da1474b94ce1360b5085baf9361704ca9468c))
* incorrect stats captured at gateway ([#2710](https://github.com/rudderlabs/rudder-server/issues/2710)) ([a6c1a16](https://github.com/rudderlabs/rudder-server/commit/a6c1a167d41d5c6c313c9802077c972f77c6dd3f))
* init jobsdb logger at the right place ([#2729](https://github.com/rudderlabs/rudder-server/issues/2729)) ([ef64bba](https://github.com/rudderlabs/rudder-server/commit/ef64bba7bdaa5d57e25bb8a2530b344736e2f816))
* jobsdb schema migration not performed against all datasets ([#2737](https://github.com/rudderlabs/rudder-server/issues/2737)) ([4d7fd5a](https://github.com/rudderlabs/rudder-server/commit/4d7fd5afe3b3cc0b71cfe77a40d368593e84b360))
* metadata in event_schema table has TotalCount which exceeds 32bit integer limits ([#2738](https://github.com/rudderlabs/rudder-server/issues/2738)) ([0cf5fd6](https://github.com/rudderlabs/rudder-server/commit/0cf5fd631137793d2c3d3d870ab32bd70d1b1931))
* no timezone while parsing ([#2671](https://github.com/rudderlabs/rudder-server/issues/2671)) ([9f006e5](https://github.com/rudderlabs/rudder-server/commit/9f006e5a3c5c08855cce15c07f569ca822459390))
* regulation-worker changes for oauth destinations ([#2730](https://github.com/rudderlabs/rudder-server/issues/2730)) ([0ed5a82](https://github.com/rudderlabs/rudder-server/commit/0ed5a82c9c4d965feb36db789d05cbb4cf6dfec2))
* removed quote Identifier on sourceDestId ([#2763](https://github.com/rudderlabs/rudder-server/issues/2763)) ([2cc87f4](https://github.com/rudderlabs/rudder-server/commit/2cc87f4b41e32f346bdc4a745f7d67b0e88f97a3))
* use local variable for workspaceId in stash backup ([#2706](https://github.com/rudderlabs/rudder-server/issues/2706)) ([b3a5fc1](https://github.com/rudderlabs/rudder-server/commit/b3a5fc1dcfdd5ca61d300bf1e476a88be9c14e8d))
* warehouse sync job queries for snowflake and bigquery ([#2740](https://github.com/rudderlabs/rudder-server/issues/2740)) ([d33d8c3](https://github.com/rudderlabs/rudder-server/commit/d33d8c3f4448b3a9fbdd20363b6c57238fefb71b))
* **warehouse:** deepsource fix for use of empty error string in errors.New ([#2731](https://github.com/rudderlabs/rudder-server/issues/2731)) ([867ce5b](https://github.com/rudderlabs/rudder-server/commit/867ce5b4d7eadbd46a6174cd1129bed7eda7fb37))
* **warehouse:** increase async job timeout ([#2721](https://github.com/rudderlabs/rudder-server/issues/2721)) ([88f1ec1](https://github.com/rudderlabs/rudder-server/commit/88f1ec1d31dd65f8cc4093fdb1754972ef016482))
* **warehouse:** syncs issues ([#2732](https://github.com/rudderlabs/rudder-server/issues/2732)) ([0941cc0](https://github.com/rudderlabs/rudder-server/commit/0941cc067e348d8d1c5f96a1271f52c92ec65615))
* **warehouse:** use correct config for columns batch size ([#2720](https://github.com/rudderlabs/rudder-server/issues/2720)) ([0e26b30](https://github.com/rudderlabs/rudder-server/commit/0e26b30f3fd38063b4180d73298a56254468c6d0))
* **warehouse:** warehouse archiver initialize ([#2697](https://github.com/rudderlabs/rudder-server/issues/2697)) ([c7af5d9](https://github.com/rudderlabs/rudder-server/commit/c7af5d9402efd299aa3cacdee63a8275490b5bb6))


### Documentation

* create SECURITY.md ([#2656](https://github.com/rudderlabs/rudder-server/issues/2656)) ([3bb21c9](https://github.com/rudderlabs/rudder-server/commit/3bb21c950ea9cdd4422086a449d9a796a21bd233))


### Miscellaneous

* add workspaceid label to router aborted events ([#2724](https://github.com/rudderlabs/rudder-server/issues/2724)) ([8a04871](https://github.com/rudderlabs/rudder-server/commit/8a0487152b844069cc301d37e8786edf599340b6))
* advertise server features in version endpoint ([#2751](https://github.com/rudderlabs/rudder-server/issues/2751)) ([73fc7ea](https://github.com/rudderlabs/rudder-server/commit/73fc7eaf72d28da519bc85feba43953a748edb74))
* by default enable max concurrent gw request limit. ([#2648](https://github.com/rudderlabs/rudder-server/issues/2648)) ([3bb21c9](https://github.com/rudderlabs/rudder-server/commit/3bb21c950ea9cdd4422086a449d9a796a21bd233))
* compact status tables before proceeding with migration ([#2688](https://github.com/rudderlabs/rudder-server/issues/2688)) ([27299f2](https://github.com/rudderlabs/rudder-server/commit/27299f2092e07c85739d16371f2d8733be9af565))
* data residency adaptations ([#2703](https://github.com/rudderlabs/rudder-server/issues/2703)) ([52d9392](https://github.com/rudderlabs/rudder-server/commit/52d939208ab57e6eb9030f22b132f635cd05d4c6))
* **deps:** bump github.com/samber/lo from 1.33.0 to 1.35.0 ([#2707](https://github.com/rudderlabs/rudder-server/issues/2707)) ([a01b515](https://github.com/rudderlabs/rudder-server/commit/a01b515f9085be24a418b7e54846a64a1d4c152d))
* **deps:** bump google.golang.org/grpc from 1.50.0 to 1.51.0 ([#2717](https://github.com/rudderlabs/rudder-server/issues/2717)) ([29f2de4](https://github.com/rudderlabs/rudder-server/commit/29f2de49608f3d38fbfb758a23c07ecd4c4a4876))
* don't use release-please in main branch ([bc0d1c7](https://github.com/rudderlabs/rudder-server/commit/bc0d1c78d0f4969056f33b286d7655d436a39124))
* enhance transformer error with more metadata ([#2742](https://github.com/rudderlabs/rudder-server/issues/2742)) ([e9b75e9](https://github.com/rudderlabs/rudder-server/commit/e9b75e92ebcd7a45ff982d7558b6bb4d52d32cde))
* ensure internal migration of large job-status datasets ([#2748](https://github.com/rudderlabs/rudder-server/issues/2748)) ([a0fc4f5](https://github.com/rudderlabs/rudder-server/commit/a0fc4f58079675e2dca5c2316a36970eb9f2bf18))
* fixing a flaky rsources test ([#2680](https://github.com/rudderlabs/rudder-server/issues/2680)) ([ad2626f](https://github.com/rudderlabs/rudder-server/commit/ad2626f697f7c548438fcaef74162e1d64e0b187))
* include missed changelogs due to rebase ([3bb21c9](https://github.com/rudderlabs/rudder-server/commit/3bb21c950ea9cdd4422086a449d9a796a21bd233))
* introduce api & repo components ([#2691](https://github.com/rudderlabs/rudder-server/issues/2691)) ([c26844e](https://github.com/rudderlabs/rudder-server/commit/c26844e3a70916556e1b917d509de3e6bd76b9df))
* introduce in-memory stats for testing ([#2735](https://github.com/rudderlabs/rudder-server/issues/2735)) ([6ac8c31](https://github.com/rudderlabs/rudder-server/commit/6ac8c3143b815284d7e91fc641c855d2d6c3ee23))
* **jobsdb:** add support for schema migration changesets to run always ([#2746](https://github.com/rudderlabs/rudder-server/issues/2746)) ([463533e](https://github.com/rudderlabs/rudder-server/commit/463533e38d43f8650a23c328f3a10eb79419e4eb))
* **jobsdb:** latest job status query optimization ([#2693](https://github.com/rudderlabs/rudder-server/issues/2693)) ([4e0008c](https://github.com/rudderlabs/rudder-server/commit/4e0008cb58c21caad118f3fc5b66638275095ac8))
* regression while starting a standalone warehouse slave ([#2743](https://github.com/rudderlabs/rudder-server/issues/2743)) ([4e8df6f](https://github.com/rudderlabs/rudder-server/commit/4e8df6f066bc5a7d25d714efe0754e8137b0b03f))
* regulation worker avoid panic in case of timeout ([#2657](https://github.com/rudderlabs/rudder-server/issues/2657)) ([3bb21c9](https://github.com/rudderlabs/rudder-server/commit/3bb21c950ea9cdd4422086a449d9a796a21bd233))
* release 1.3.1 ([#2708](https://github.com/rudderlabs/rudder-server/issues/2708)) ([c96169d](https://github.com/rudderlabs/rudder-server/commit/c96169dc2ae0ad75a92793d264ea4f3279894905))
* release 1.3.2 ([#2713](https://github.com/rudderlabs/rudder-server/issues/2713)) ([bca84b7](https://github.com/rudderlabs/rudder-server/commit/bca84b732dd48edb2c3df6f32a317b1bb1893b8d))
* release 1.3.3 ([#2726](https://github.com/rudderlabs/rudder-server/issues/2726)) ([bc6afca](https://github.com/rudderlabs/rudder-server/commit/bc6afcaf5c6d5af7f2e7a8e4de6c15d43aaf831b))
* remove redundant/duplicate add_ds distributed lock ([#2769](https://github.com/rudderlabs/rudder-server/issues/2769)) ([808f02d](https://github.com/rudderlabs/rudder-server/commit/808f02d16cb94e0ad5173d9c7bb68e1445f44088))
* safe database initialisation and schema migration during startup ([#2734](https://github.com/rudderlabs/rudder-server/issues/2734)) ([cf80d67](https://github.com/rudderlabs/rudder-server/commit/cf80d67dd0116fe589d7ede06ca7781aa9fc2ec5))
* set max connections to readonly jobsdbs ([#2745](https://github.com/rudderlabs/rudder-server/issues/2745)) ([5e8f73d](https://github.com/rudderlabs/rudder-server/commit/5e8f73dd021206deff10629f4cae6e0c1965d80f))
* update config backend url domain name ([#2699](https://github.com/rudderlabs/rudder-server/issues/2699)) ([9e06351](https://github.com/rudderlabs/rudder-server/commit/9e06351b921fb9e6d40878002b8b49efbada1e48))
* use azure-sql image with m1 compatible healthcheck ([#2702](https://github.com/rudderlabs/rudder-server/issues/2702)) ([4f0d189](https://github.com/rudderlabs/rudder-server/commit/4f0d189f5e1412d96656e7fa4c4749aa27f650cc))
* use bugsnag in router and processor goroutines ([#2686](https://github.com/rudderlabs/rudder-server/issues/2686)) ([3bb21c9](https://github.com/rudderlabs/rudder-server/commit/3bb21c950ea9cdd4422086a449d9a796a21bd233))
* using arm64 compatible images if necessary ([#2670](https://github.com/rudderlabs/rudder-server/issues/2670)) ([3bb21c9](https://github.com/rudderlabs/rudder-server/commit/3bb21c950ea9cdd4422086a449d9a796a21bd233))
* **warehouse:** handle schema change ([#2654](https://github.com/rudderlabs/rudder-server/issues/2654)) ([d01f98b](https://github.com/rudderlabs/rudder-server/commit/d01f98b705c46235abfd4883b58229aa1fba371f))
* **warehouse:** use fastUUID with google UUID generation ([#2598](https://github.com/rudderlabs/rudder-server/issues/2598)) ([07093b1](https://github.com/rudderlabs/rudder-server/commit/07093b17a454b25b8ce873c9129f953d37ffa91b))

## [1.3.3](https://github.com/rudderlabs/rudder-server/compare/v1.3.2...v1.3.3) (2022-11-23)


### Bug Fixes

* goroutine leak in lock.AsyncLockWithCtx ([#2722](https://github.com/rudderlabs/rudder-server/issues/2722)) ([7597ecf](https://github.com/rudderlabs/rudder-server/commit/7597ecfe41b10b4eaaa91077971c5354fad89ad2))

## [1.3.2](https://github.com/rudderlabs/rudder-server/compare/v1.3.1...v1.3.2) (2022-11-17)


### Bug Fixes

* batch router event delivery time ([#2711](https://github.com/rudderlabs/rudder-server/issues/2711)) ([3782597](https://github.com/rudderlabs/rudder-server/commit/3782597f469cfda6dbe8d30689b4483becf63fec))
* incorrect stats captured at gateway ([#2710](https://github.com/rudderlabs/rudder-server/issues/2710)) ([52e8fa0](https://github.com/rudderlabs/rudder-server/commit/52e8fa0e6a90cac218c24a7491f8d3a9fbce33d6))

## [1.3.1](https://github.com/rudderlabs/rudder-server/compare/v1.3.0...v1.3.1) (2022-11-16)


### Bug Fixes

* use local variable for workspaceId in stash backup ([#2706](https://github.com/rudderlabs/rudder-server/issues/2706)) ([f0d3612](https://github.com/rudderlabs/rudder-server/commit/f0d36125a7cf8ef0e8ccf2c1d2134d40a62fd732))

## [1.3.0](https://github.com/rudderlabs/rudder-server/compare/v1.2.0...v1.3.0) (2022-11-10)


### Features

* adding metadata in the proxy request ([#2622](https://github.com/rudderlabs/rudder-server/issues/2622)) ([f6f91ea](https://github.com/rudderlabs/rudder-server/commit/f6f91eaeffce0726781e821a3d54cf0c249262fa))
* **destination:** bqstream - add support for batch of properties ([#2367](https://github.com/rudderlabs/rudder-server/issues/2367)) ([73baf76](https://github.com/rudderlabs/rudder-server/commit/73baf766915ad14247666b8233383738c5e0e057))
* **router:** avoid worker starvation during job pickup ([fee04b7](https://github.com/rudderlabs/rudder-server/commit/fee04b75c078f7b19554ea8f671ac021d89b7222))
* **router:** avoid worker starvation during job pickup ([#2379](https://github.com/rudderlabs/rudder-server/issues/2379)) ([0ec74d1](https://github.com/rudderlabs/rudder-server/commit/0ec74d1a4d34743ac362615530b5dbaa14cb03cc))
* support for config to custom destinations ([#2625](https://github.com/rudderlabs/rudder-server/issues/2625)) ([cb230b0](https://github.com/rudderlabs/rudder-server/commit/cb230b0595dd4f598d0aa248dac294135e09480f))
* support initialisation of producer without topic for kafka, azure event hub and confluent cloud ([#2569](https://github.com/rudderlabs/rudder-server/issues/2569)) ([0312c55](https://github.com/rudderlabs/rudder-server/commit/0312c5523538de3e67d9093727227da323f00961))
* support reporting pii filter based on config backend ([#2655](https://github.com/rudderlabs/rudder-server/issues/2655)) ([ef95eba](https://github.com/rudderlabs/rudder-server/commit/ef95ebacacf69f46253d5032e2a28a4fd6793421))
* user suppressions adaptations for namespaces ([#2604](https://github.com/rudderlabs/rudder-server/issues/2604)) ([5c26d1b](https://github.com/rudderlabs/rudder-server/commit/5c26d1bd8262098adf1cb4bddb155f189ee71cc9))
* **warehouse:** added base support for s3 datalake deletion as part of regulation API. ([#2515](https://github.com/rudderlabs/rudder-server/issues/2515)) ([4369abf](https://github.com/rudderlabs/rudder-server/commit/4369abfc0e67677553c269d89cc6cc087d75a7ab))
* **warehouse:** batching of alter add statements  ([#2484](https://github.com/rudderlabs/rudder-server/issues/2484)) ([37d32f1](https://github.com/rudderlabs/rudder-server/commit/37d32f1e68e4ac9ac05c95ea62e099d7dd8afe88))
* **warehouse:** unrecognized schema in warehouse ([#2638](https://github.com/rudderlabs/rudder-server/issues/2638)) ([366c1f5](https://github.com/rudderlabs/rudder-server/commit/366c1f51cf71ed97105ee91699e437e2829ac31f))


### Bug Fixes

* always use a sql safe table name in failed events manager ([#2664](https://github.com/rudderlabs/rudder-server/issues/2664)) ([0d061ff](https://github.com/rudderlabs/rudder-server/commit/0d061ff2d8c16845179d215bf8012afceba12a30))
* **batchrouter:** concurrent modification of job parameters causes panic ([#2631](https://github.com/rudderlabs/rudder-server/issues/2631)) ([79e3e34](https://github.com/rudderlabs/rudder-server/commit/79e3e34199f18b48575cc8c4cf08091f8044084f))
* changed query to accept user input in prepared sql statement ([#2652](https://github.com/rudderlabs/rudder-server/issues/2652)) ([2f956b7](https://github.com/rudderlabs/rudder-server/commit/2f956b7eb3d5eb2de3e79d7df2c87405af25071e))
* close init after assigning storage settings ([#2678](https://github.com/rudderlabs/rudder-server/issues/2678)) ([4986595](https://github.com/rudderlabs/rudder-server/commit/4986595e3a05d832c32c4befa13e1d29f198b499))
* **destination:** empty oauth account check ([#2675](https://github.com/rudderlabs/rudder-server/issues/2675)) ([1584352](https://github.com/rudderlabs/rudder-server/commit/1584352ccba4a293f928cc79987a65e70d0fa2db))
* don't ignore stats middleware template path calculation ([#2594](https://github.com/rudderlabs/rudder-server/issues/2594)) ([f589f5f](https://github.com/rudderlabs/rudder-server/commit/f589f5f25137b72d3d55eabe47774f5b5fec05c9))
* gcs manager cancels context ([#2662](https://github.com/rudderlabs/rudder-server/issues/2662)) ([0964e83](https://github.com/rudderlabs/rudder-server/commit/0964e839671515645f8a3235779456cc3e6e398f))
* golangci-lint issues ([#2641](https://github.com/rudderlabs/rudder-server/issues/2641)) ([c9bd5d4](https://github.com/rudderlabs/rudder-server/commit/c9bd5d4dd12d7e33704044588686ac0965e67ce4))
* jobsDB backup query time ([#2521](https://github.com/rudderlabs/rudder-server/issues/2521)) ([46b5b3f](https://github.com/rudderlabs/rudder-server/commit/46b5b3f3f47a48e55507bd26d65dd32b3e669941))
* **jobsdb:** update cache after transaction completes ([#2567](https://github.com/rudderlabs/rudder-server/issues/2567)) ([2d70da7](https://github.com/rudderlabs/rudder-server/commit/2d70da79f60b9f90cb0fde7791acb71cc1ca94f0))
* only close response body in oauth handler in case of no error ([#2593](https://github.com/rudderlabs/rudder-server/issues/2593)) ([83ace48](https://github.com/rudderlabs/rudder-server/commit/83ace48bc5d77d0ae15f6a12b3e87e77d970de7c))
* page size fixed irrespectiveof suppressAPIToken ([#2611](https://github.com/rudderlabs/rudder-server/issues/2611)) ([71d8c99](https://github.com/rudderlabs/rudder-server/commit/71d8c999f05c09a35ed7270750464a2913e23992))
* preferences should be false incase of invalid bucket ([#2661](https://github.com/rudderlabs/rudder-server/issues/2661)) ([725e9e7](https://github.com/rudderlabs/rudder-server/commit/725e9e75860df8ea872b0802481dc32116160738))
* properly escape table name when querying for failed events ([#2663](https://github.com/rudderlabs/rudder-server/issues/2663)) ([9c009d9](https://github.com/rudderlabs/rudder-server/commit/9c009d9775abc99e72fc470f4c4c8e8f1775e82a))
* remove gateway db write panic ([#2644](https://github.com/rudderlabs/rudder-server/issues/2644)) ([60bc174](https://github.com/rudderlabs/rudder-server/commit/60bc174cf8cc317aca24224ed63202ae0632da77))
* removing the backup bucket env check to determine if backup is enabled ([#2668](https://github.com/rudderlabs/rudder-server/issues/2668)) ([ea8cf4c](https://github.com/rudderlabs/rudder-server/commit/ea8cf4cb7da4f6ea0dff66b78d87f18451f4e288))
* reset job status ids during internal migration ([#2684](https://github.com/rudderlabs/rudder-server/issues/2684)) ([3cffe02](https://github.com/rudderlabs/rudder-server/commit/3cffe02fd164fc5a2d0ecd79ea10330e8c431c06))
* router destinationsMap access ([#2582](https://github.com/rudderlabs/rudder-server/issues/2582)) ([3770720](https://github.com/rudderlabs/rudder-server/commit/3770720c400880c529842cca986184ff1e8cfb62))
* send router transform failures to live events ([#2637](https://github.com/rudderlabs/rudder-server/issues/2637)) ([6931b17](https://github.com/rudderlabs/rudder-server/commit/6931b170881f07bbe3fea1a82c28fa30dc980b91))
* take workpaceid from config backend key ([#2683](https://github.com/rudderlabs/rudder-server/issues/2683)) ([931cb5c](https://github.com/rudderlabs/rudder-server/commit/931cb5c02374d3c2de96b90d3afc641ea0b41005))
* use enterprise token from env as fallback ([#2667](https://github.com/rudderlabs/rudder-server/issues/2667)) ([56f0f23](https://github.com/rudderlabs/rudder-server/commit/56f0f23f2aced8069d057ee98911c009e3541008))
* use proper status code to handle warehouse process ([#2659](https://github.com/rudderlabs/rudder-server/issues/2659)) ([a53657d](https://github.com/rudderlabs/rudder-server/commit/a53657d958e7da9d06c7786800ec7a3fc8ce388a))
* use sum64 to avoid checkptr race bug ([#2645](https://github.com/rudderlabs/rudder-server/issues/2645)) ([126cbdf](https://github.com/rudderlabs/rudder-server/commit/126cbdf1f42446683cff383f496ed7ba919d438a))
* **warehouse:** id resolution index issue ([#2676](https://github.com/rudderlabs/rudder-server/issues/2676)) ([8ddfb8e](https://github.com/rudderlabs/rudder-server/commit/8ddfb8edf38bb3702b34ddaeb231117703c1ec48))
* **warehouse:** parquet oom and ftr changes ([#2599](https://github.com/rudderlabs/rudder-server/issues/2599)) ([b820a55](https://github.com/rudderlabs/rudder-server/commit/b820a5551cb72a368db712da9160d56af101f588))
* **warehouse:** read unlock in historic identities ([#2592](https://github.com/rudderlabs/rudder-server/issues/2592)) ([09dba21](https://github.com/rudderlabs/rudder-server/commit/09dba218a2f7cf3ff8fdd706f6a0842e21aea975))


### Miscellaneous

* add github action for prerelease workflow ([#2660](https://github.com/rudderlabs/rudder-server/issues/2660)) ([43dde0c](https://github.com/rudderlabs/rudder-server/commit/43dde0c6f8abf72c85c3225e349b48384345d5af))
* add source to event_delivery metric ([#2642](https://github.com/rudderlabs/rudder-server/issues/2642)) ([fcf9e5e](https://github.com/rudderlabs/rudder-server/commit/fcf9e5e204ed9cce34cdb8a5bbcb941a3d86d73b))
* added status table cleanup logic before backup with code refactor ([#2542](https://github.com/rudderlabs/rudder-server/issues/2542)) ([9196f8f](https://github.com/rudderlabs/rudder-server/commit/9196f8f6986a325bdf7b5247c472cd238000e409))
* adding log entry to multi tenant test ([#2565](https://github.com/rudderlabs/rudder-server/issues/2565)) ([8444433](https://github.com/rudderlabs/rudder-server/commit/844443360a89879ee9ac15489e6d99d2cc5b7c34))
* address snyk vulnerabilities ([#2579](https://github.com/rudderlabs/rudder-server/issues/2579)) ([d1b1988](https://github.com/rudderlabs/rudder-server/commit/d1b1988dbff51694c75014b1d1f25a80bf572af2))
* applying 1.2.2 hotfixes to main branch ([#2585](https://github.com/rudderlabs/rudder-server/issues/2585)) ([71c8a15](https://github.com/rudderlabs/rudder-server/commit/71c8a15fe7b961fa19adbfd2edd7f12c9e6b3d46))
* applying 1.2.4 hotfixes to main branch ([#2597](https://github.com/rudderlabs/rudder-server/issues/2597)) ([0e1da7e](https://github.com/rudderlabs/rudder-server/commit/0e1da7ef944528bc86be358c9777415f00cae337))
* backup support for new multitenant system ([#2549](https://github.com/rudderlabs/rudder-server/issues/2549)) ([4741989](https://github.com/rudderlabs/rudder-server/commit/4741989750b8a1ef12c7acf2f10d45ee4453ef5f))
* clean up unused variables ([#2647](https://github.com/rudderlabs/rudder-server/issues/2647)) ([5541e7e](https://github.com/rudderlabs/rudder-server/commit/5541e7e3d47110ccd145cd71bec1f3645c9da428))
* cleanup unused code ([#2561](https://github.com/rudderlabs/rudder-server/issues/2561)) ([4de6105](https://github.com/rudderlabs/rudder-server/commit/4de6105b37722319d9e67fa9ef560987b5fe52d9))
* cleanup unused/obsolete code ([#2612](https://github.com/rudderlabs/rudder-server/issues/2612)) ([f13ea33](https://github.com/rudderlabs/rudder-server/commit/f13ea3397bea593208f033991e8dd8850ed43bcf))
* fix defect with router destinations map access event order ([#2589](https://github.com/rudderlabs/rudder-server/issues/2589)) ([a9d515e](https://github.com/rudderlabs/rudder-server/commit/a9d515e83927171ac852d864e15a2b272220b4cf))
* fix replay bugs ([#2653](https://github.com/rudderlabs/rudder-server/issues/2653)) ([8ac05c2](https://github.com/rudderlabs/rudder-server/commit/8ac05c2fa6a0b26f3cfba4b62600bed8d23314a5))
* improve grpc tooling and upgrade setup-go to v3 ([#2553](https://github.com/rudderlabs/rudder-server/issues/2553)) ([ab20ad6](https://github.com/rudderlabs/rudder-server/commit/ab20ad6344e388738d19c3651bc17d8deff12917))
* internal migration in postgres ([#2559](https://github.com/rudderlabs/rudder-server/issues/2559)) ([3cb2ec6](https://github.com/rudderlabs/rudder-server/commit/3cb2ec6c60d9d46cb3af7739e63cd7fb1808a998))
* **jobsdb:** use a different advisory lock for different table prefixes ([#2575](https://github.com/rudderlabs/rudder-server/issues/2575)) ([26b218c](https://github.com/rudderlabs/rudder-server/commit/26b218c7413e04fc24ea6b8f549810664a6465f2))
* modified statsMiddleware to be generic ([#2626](https://github.com/rudderlabs/rudder-server/issues/2626)) ([b6ce9b9](https://github.com/rudderlabs/rudder-server/commit/b6ce9b98859b1667660f2b313cbb40287cce61ba))
* release 1.2.1 ([#2573](https://github.com/rudderlabs/rudder-server/issues/2573)) ([eb705df](https://github.com/rudderlabs/rudder-server/commit/eb705dff53a788a517a9f4e43c5fc328dab71a39))
* release 1.2.5 ([#2602](https://github.com/rudderlabs/rudder-server/issues/2602)) ([854e359](https://github.com/rudderlabs/rudder-server/commit/854e359db8c5a94d445408604e200a3100b4cd75))
* remove leftover flag.Parse() ([#2643](https://github.com/rudderlabs/rudder-server/issues/2643)) ([3659e12](https://github.com/rudderlabs/rudder-server/commit/3659e12e432e4be61aab9c836164c355f720284a))
* rsources flaky test - start services before all ([#2650](https://github.com/rudderlabs/rudder-server/issues/2650)) ([1c49e96](https://github.com/rudderlabs/rudder-server/commit/1c49e960aa6ee0a76f9a1e54408bd54d3fb1a2be))
* upgrade GO version to 1.19 ([#2635](https://github.com/rudderlabs/rudder-server/issues/2635)) ([768be08](https://github.com/rudderlabs/rudder-server/commit/768be08ff100bcdb04e37e49e7dc7c134adbe970))
* use gotestsum for test execution ([#2586](https://github.com/rudderlabs/rudder-server/issues/2586)) ([a194b0c](https://github.com/rudderlabs/rudder-server/commit/a194b0c4d840b54c54991008d0d1412b5d952b99))
* use WriteTimeout instead of Gateway.pendingEventsQueryTimeout ([#2649](https://github.com/rudderlabs/rudder-server/issues/2649)) ([e9aff77](https://github.com/rudderlabs/rudder-server/commit/e9aff77c4a8c20360e1bebf5d0f06713e8f30b0d))
* using error from router http client ([#2628](https://github.com/rudderlabs/rudder-server/issues/2628)) ([a6e253b](https://github.com/rudderlabs/rudder-server/commit/a6e253be09ec2b9b466570ca23a34b1c4584e302))
* **warehouse:** add user transformer url env ([#2651](https://github.com/rudderlabs/rudder-server/issues/2651)) ([00ba231](https://github.com/rudderlabs/rudder-server/commit/00ba23162e3b05cfad753cd38cbe75faab5b8efc))
* **warehouse:** fix log level of async jobs ([#2617](https://github.com/rudderlabs/rudder-server/issues/2617)) ([078bf76](https://github.com/rudderlabs/rudder-server/commit/078bf76d2c3f7f776ca501d8c31e3358cabb8cf7))
* **warehouse:** verify workspace ID in stats ([#2615](https://github.com/rudderlabs/rudder-server/issues/2615)) ([dceaf29](https://github.com/rudderlabs/rudder-server/commit/dceaf29eb63e9313d24ccc5757ccd3c0967c4223))
* **warehouse:** warehouse formatting changes ([#2568](https://github.com/rudderlabs/rudder-server/issues/2568)) ([888f6f8](https://github.com/rudderlabs/rudder-server/commit/888f6f8ffc22f0f87fc4da36b7c34a7ca5669b44))

## [1.2.5](https://github.com/rudderlabs/rudder-server/compare/v1.2.4...v1.2.5) (2022-10-20)


### Bug Fixes

* **warehouse:** parquet oom and ftr changes ([#2599](https://github.com/rudderlabs/rudder-server/issues/2599)) ([ff07f37](https://github.com/rudderlabs/rudder-server/commit/ff07f37b299fc320bcfeac697de9a42ace157e6b))

## [1.2.4](https://github.com/rudderlabs/rudder-server/compare/v1.2.3...v1.2.4) (2022-10-19)


### Bug Fixes

* **warehouse:** default job type ([#2595](https://github.com/rudderlabs/rudder-server/issues/2595)) ([fd2652a](https://github.com/rudderlabs/rudder-server/commit/fd2652a0849c390879461baf520dc2cdb90dbb9e))

## [1.2.3](https://github.com/rudderlabs/rudder-server/compare/v1.2.2...v1.2.3) (2022-10-19)


### Bug Fixes

* **warehouse:** remove bad unlock ([#2590](https://github.com/rudderlabs/rudder-server/issues/2590)) ([aba7893](https://github.com/rudderlabs/rudder-server/commit/aba7893850dbb5ed224bc82bc19f1924b65874d2))

## [1.2.2](https://github.com/rudderlabs/rudder-server/compare/v1.2.1...v1.2.2) (2022-10-19)


### Bug Fixes

* **jobsdb:** race - repeat job count calculation after acquiring migration lock ([#2583](https://github.com/rudderlabs/rudder-server/issues/2583)) ([87f9768](https://github.com/rudderlabs/rudder-server/commit/87f9768b2edac095cba6fcc21ea320ef2d56cde4))

## [1.2.1](https://github.com/rudderlabs/rudder-server/compare/v1.2.0...v1.2.1) (2022-10-14)


### Bug Fixes

* **jobsdb:** update cache after transaction completes ([#2567](https://github.com/rudderlabs/rudder-server/issues/2567)) ([6c0db53](https://github.com/rudderlabs/rudder-server/commit/6c0db5300848b234c994b3495c88caa1dc979ab1))

## [1.2.0](https://github.com/rudderlabs/rudder-server/compare/v1.1.0...v1.2.0) (2022-10-12)


### Features

* add support for role based auth flag ([#2519](https://github.com/rudderlabs/rudder-server/issues/2519)) ([810bb5d](https://github.com/rudderlabs/rudder-server/commit/810bb5d183c9116d667c975fe9bf9d3de50af57e))
* add support iam role support for warehouse destinations ([#2496](https://github.com/rudderlabs/rudder-server/issues/2496)) ([867123a](https://github.com/rudderlabs/rudder-server/commit/867123af01850d3221a2821481b5362b3d480682))
* addition of Azure SAS Tokens for Azure Object storage destinations  ([#2358](https://github.com/rudderlabs/rudder-server/issues/2358)) ([cf5afe1](https://github.com/rudderlabs/rudder-server/commit/cf5afe175bde39e4e27f5946e4fd029b1b46afdf))
* changes to support variadic keys for deletion from API dest. ([#2457](https://github.com/rudderlabs/rudder-server/issues/2457)) ([1950713](https://github.com/rudderlabs/rudder-server/commit/19507133f98cab63b4133e3a5e623b7dcb408aae))
* **core:** logical replication monitoring query routine ([#2436](https://github.com/rudderlabs/rudder-server/issues/2436)) ([8271aab](https://github.com/rudderlabs/rudder-server/commit/8271aabffd687cf5e4ea9fea2a833d93268e2207))
* **destination:** add new tags to router-aborted-count alert definition ([#2514](https://github.com/rudderlabs/rudder-server/issues/2514)) ([60bc1be](https://github.com/rudderlabs/rudder-server/commit/60bc1be9755de0898aa6c126a86ae51a6a039b4f))
* introduce features/settings client ([#2377](https://github.com/rudderlabs/rudder-server/issues/2377)) ([711f266](https://github.com/rudderlabs/rudder-server/commit/711f26672fdf477c4c9a3f94a370a103534e30b7))
* updating supportedDestinations in api.go ([#2468](https://github.com/rudderlabs/rudder-server/issues/2468)) ([3a2e75c](https://github.com/rudderlabs/rudder-server/commit/3a2e75c4bf5887f4a6848f966041602feaca5627))
* warehouse_jobs support for async warehouse jobs ([#2319](https://github.com/rudderlabs/rudder-server/issues/2319)) ([73cc48a](https://github.com/rudderlabs/rudder-server/commit/73cc48ade5ea52eaf64c7232a79d79a5ce241107))
* **warehouse:** added warehouse features ([#2545](https://github.com/rudderlabs/rudder-server/issues/2545)) ([8ea8be5](https://github.com/rudderlabs/rudder-server/commit/8ea8be571129560d985273fe6805afdf1716b1ae))
* **warehouse:** introduce workspace id in warehouse  ([#2523](https://github.com/rudderlabs/rudder-server/issues/2523)) ([2c5fa3d](https://github.com/rudderlabs/rudder-server/commit/2c5fa3de3cb0689b0d1d89f41875a7caab948c1f))
* **warehouse:** skipping scanning the entire table for duplicates in redshift ([#2518](https://github.com/rudderlabs/rudder-server/issues/2518)) ([104410a](https://github.com/rudderlabs/rudder-server/commit/104410a2d03f671b9b7abfa07ca260d0dbb9e09c))
* **warehouse:** timeout during warehouse table count ([#2543](https://github.com/rudderlabs/rudder-server/issues/2543)) ([b2b1c08](https://github.com/rudderlabs/rudder-server/commit/b2b1c0822e92575ae64de3a45ca22a35d552cfdd))


### Bug Fixes

* **core:** cache backend config and block processor ([#2225](https://github.com/rudderlabs/rudder-server/issues/2225)) ([40fe19d](https://github.com/rudderlabs/rudder-server/commit/40fe19d4cbd42ed89e0b1cdbb958320605c35f99))
* json out of bounds in batchrouter ([#2465](https://github.com/rudderlabs/rudder-server/issues/2465)) ([2bf0f6a](https://github.com/rudderlabs/rudder-server/commit/2bf0f6a3ed3a3e92ba33d3f36371c30934c99c13))
* only report features on master / standalone warehouse ([#2483](https://github.com/rudderlabs/rudder-server/issues/2483)) ([33ba5ef](https://github.com/rudderlabs/rudder-server/commit/33ba5ef6fe72905ee0269b1057f694d3e6cf7090))
* remove custom credentials chain to use default ([#2485](https://github.com/rudderlabs/rudder-server/issues/2485)) ([de0fe36](https://github.com/rudderlabs/rudder-server/commit/de0fe363606e8e013df147b88d8aaefd8afc9222))
* **router:** preserve event order while draining a previously failed job ([#2546](https://github.com/rudderlabs/rudder-server/issues/2546)) ([f0654b0](https://github.com/rudderlabs/rudder-server/commit/f0654b01e9dcc127b2da04bd46a63af7223bf116))
* silent backup ds drop ([#2550](https://github.com/rudderlabs/rudder-server/issues/2550)) ([4fe3038](https://github.com/rudderlabs/rudder-server/commit/4fe30388a12a2fba034ba4134d8c34f9a5297806))
* to prevent migration of tables every loop after maxdsretention is passed ([#2554](https://github.com/rudderlabs/rudder-server/issues/2554)) ([af27add](https://github.com/rudderlabs/rudder-server/commit/af27addda3bf01d41367621d789d902611c8f39c))
* use workspace id as aws iam role external id ([#2386](https://github.com/rudderlabs/rudder-server/issues/2386)) ([bced8d5](https://github.com/rudderlabs/rudder-server/commit/bced8d58bf8d2a880c41f9f26e965d64c1efdd76))
* **warehouse:** omit view tables while fetching schema ([#2482](https://github.com/rudderlabs/rudder-server/issues/2482)) ([74f268c](https://github.com/rudderlabs/rudder-server/commit/74f268ca1d9d63f739e48de36f86a10abe38c868))
* **warehouse:** typo with fetch schema for bigquery ([#2556](https://github.com/rudderlabs/rudder-server/issues/2556)) ([ce69ae3](https://github.com/rudderlabs/rudder-server/commit/ce69ae3bb4a6a56c7e39555a76bee22c4b7ea4c0))


### Documentation

* docker fails to parse quotes in env value ([#2345](https://github.com/rudderlabs/rudder-server/issues/2345)) ([67584f7](https://github.com/rudderlabs/rudder-server/commit/67584f7fde97afdf696ae60dc2a801fb2a1eef06))
* remove unnecessary bold style in README ([#2509](https://github.com/rudderlabs/rudder-server/issues/2509)) ([1392de1](https://github.com/rudderlabs/rudder-server/commit/1392de1f3dd0bf044214002166766bf8ee08d901))
* v1.0 announcement and event link ([#2400](https://github.com/rudderlabs/rudder-server/issues/2400)) ([44f3786](https://github.com/rudderlabs/rudder-server/commit/44f3786231f52a095d6c7f655b0ccda7e93ef2b8))


### Miscellaneous

* add object storage support to replay ([#2277](https://github.com/rudderlabs/rudder-server/issues/2277)) ([e9e15b9](https://github.com/rudderlabs/rudder-server/commit/e9e15b9adbe24d326e2222520bfc52601be5ad72))
* add reason tag in failed requests and failed events stats ([#2430](https://github.com/rudderlabs/rudder-server/issues/2430)) ([a6137a9](https://github.com/rudderlabs/rudder-server/commit/a6137a965c65b7558e64fa1bb08f973474585c12))
* add replay support for all object storage ([e9e15b9](https://github.com/rudderlabs/rudder-server/commit/e9e15b9adbe24d326e2222520bfc52601be5ad72))
* add resource tags in metrics ([#2462](https://github.com/rudderlabs/rudder-server/issues/2462)) ([2f73704](https://github.com/rudderlabs/rudder-server/commit/2f737046dd8f29d0b249dff8b06fbd6c9dcc0da0))
* added pre_drop_table count metrics ([#2441](https://github.com/rudderlabs/rudder-server/issues/2441)) ([869d694](https://github.com/rudderlabs/rudder-server/commit/869d694c0a1cc7d352208e66176cc0c3d530ed00))
* added rudder-server config metrics with version and other details as tag ([#2445](https://github.com/rudderlabs/rudder-server/issues/2445)) ([da55a86](https://github.com/rudderlabs/rudder-server/commit/da55a8689048b959d75be3958e65f59d34c537d7))
* applying 1.1.1 hotfixes to main branch ([#2449](https://github.com/rudderlabs/rudder-server/issues/2449)) ([ac9afbd](https://github.com/rudderlabs/rudder-server/commit/ac9afbd893d1975a60bb3316ef68c1f55d2c9fa8))
* applying 1.1.2 hotfixes to main branch  ([#2474](https://github.com/rudderlabs/rudder-server/issues/2474)) ([575c9e4](https://github.com/rudderlabs/rudder-server/commit/575c9e40479316e05ce993f70cb8a4bdd694c824))
* change base image to alpine for build and prod ([#2480](https://github.com/rudderlabs/rudder-server/issues/2480)) ([4593f65](https://github.com/rudderlabs/rudder-server/commit/4593f659a9846651ff051404ddbeae4b41690d96))
* clean up pathfinder which is related to old migrator code. ([#2479](https://github.com/rudderlabs/rudder-server/issues/2479)) ([3230fc6](https://github.com/rudderlabs/rudder-server/commit/3230fc62a6cdbfe1d13f0642eb38fa5c711b5b07))
* config package ([#2439](https://github.com/rudderlabs/rudder-server/issues/2439)) ([2ce9210](https://github.com/rudderlabs/rudder-server/commit/2ce92105e3f2e896422419d998989cfc065996dc))
* dataset index calculation ([#2512](https://github.com/rudderlabs/rudder-server/issues/2512)) ([bfba9cf](https://github.com/rudderlabs/rudder-server/commit/bfba9cf230e00a1ac567779514f0cb475a0a0f40))
* **deps:** bump github.com/mitchellh/mapstructure from 1.4.1 to 1.5.0 ([#2442](https://github.com/rudderlabs/rudder-server/issues/2442)) ([79c63e5](https://github.com/rudderlabs/rudder-server/commit/79c63e5e81894f99976d26071d2f5d9ed793485e))
* **deps:** bump github.com/segmentio/kafka-go from 0.4.32 to 0.4.35 ([#2455](https://github.com/rudderlabs/rudder-server/issues/2455)) ([3441862](https://github.com/rudderlabs/rudder-server/commit/34418627770d94ce74fecbb51ad53194305d9d9d))
* **deps:** bump github.com/snowflakedb/gosnowflake from 1.6.3 to 1.6.13 ([#2432](https://github.com/rudderlabs/rudder-server/issues/2432)) ([7ae6421](https://github.com/rudderlabs/rudder-server/commit/7ae6421664c0214493af021fd891c5719ff21638))
* **deps:** bump go.etcd.io/etcd/client/v3 from 3.5.2 to 3.5.5 ([#2499](https://github.com/rudderlabs/rudder-server/issues/2499)) ([6ece30e](https://github.com/rudderlabs/rudder-server/commit/6ece30ea7c23a30fc38c0c7fe54016c2b14e3d8a))
* disable deepsource transformer ([0466ec6](https://github.com/rudderlabs/rudder-server/commit/0466ec69c1ba440c2b629c3fd6bafa7375036be8))
* disable semantic PR single commit validation ([#2487](https://github.com/rudderlabs/rudder-server/issues/2487)) ([261345e](https://github.com/rudderlabs/rudder-server/commit/261345e5d349fb13d84c6b0966ed2afd45c813af))
* drop old migrator ([#2417](https://github.com/rudderlabs/rudder-server/issues/2417)) ([870bccf](https://github.com/rudderlabs/rudder-server/commit/870bccf35498e845538edca100d7599c2ce34dc0))
* excluding destId tag for free customers ([#2555](https://github.com/rudderlabs/rudder-server/issues/2555)) ([18b7f7b](https://github.com/rudderlabs/rudder-server/commit/18b7f7b253c300200a72194395a0288c6d27f64d))
* fix defect and use noCache if database setup fails during cache.Start ([#2537](https://github.com/rudderlabs/rudder-server/issues/2537)) ([89afba3](https://github.com/rudderlabs/rudder-server/commit/89afba3de0342549a73923678587f87afde48f0b))
* fix error log defect in processor's transformer ([#2547](https://github.com/rudderlabs/rudder-server/issues/2547)) ([f49df7f](https://github.com/rudderlabs/rudder-server/commit/f49df7f0bae554e430c7bf2047837b59471a18b3))
* fix flaky tests ([#2424](https://github.com/rudderlabs/rudder-server/issues/2424)) ([dadb4df](https://github.com/rudderlabs/rudder-server/commit/dadb4df8482e40a5211c290f0053e4cc90420330))
* fix race defect after stats refactoring ([#2511](https://github.com/rudderlabs/rudder-server/issues/2511)) ([13e28a0](https://github.com/rudderlabs/rudder-server/commit/13e28a02ead0458d57e47f00fa42cda3d7cdfa60))
* fix unused method receiver ([#2498](https://github.com/rudderlabs/rudder-server/issues/2498)) ([d17ece5](https://github.com/rudderlabs/rudder-server/commit/d17ece5ce7ddf0f9086c0a31d64dce9bd89aa37c))
* gateway middleware refactoring ([#2416](https://github.com/rudderlabs/rudder-server/issues/2416)) ([1ea77a0](https://github.com/rudderlabs/rudder-server/commit/1ea77a0cd4c169e2fa4542c731a374ccfaa3a058))
* include matched template path in gateway's request metrics ([#2531](https://github.com/rudderlabs/rudder-server/issues/2531)) ([ded763c](https://github.com/rudderlabs/rudder-server/commit/ded763c43443cf475177803f26e6b61bfbc87a56))
* include status code in pipeline_processed_events metric ([#2450](https://github.com/rudderlabs/rudder-server/issues/2450)) ([45936bb](https://github.com/rudderlabs/rudder-server/commit/45936bb72ce31b7ea749e2500341c024e78a5387))
* introduce tooling for local development ([#2413](https://github.com/rudderlabs/rudder-server/issues/2413)) ([85b0342](https://github.com/rudderlabs/rudder-server/commit/85b034229adf2c5a2a2969d2ee4a21c2773abef2))
* introduced log & stats for retry of  jobsDB execute & query methods ([#2434](https://github.com/rudderlabs/rudder-server/issues/2434)) ([c1b90f1](https://github.com/rudderlabs/rudder-server/commit/c1b90f1d453b32c287326914e1134df887848c06))
* **jobsdb:** introduce context aware mutex locks,  transactional migrations & cancelable maintenance operations ([#2505](https://github.com/rudderlabs/rudder-server/issues/2505)) ([096db9c](https://github.com/rudderlabs/rudder-server/commit/096db9c91367341763a5f88cabec91dd08e22fa4))
* kafka cloud platform CI integration ([#2504](https://github.com/rudderlabs/rudder-server/issues/2504)) ([1f1c989](https://github.com/rudderlabs/rudder-server/commit/1f1c98911368e3355a4ea04d61db04fee5038816))
* limit queries to ds ([#2446](https://github.com/rudderlabs/rudder-server/issues/2446)) ([082b9f5](https://github.com/rudderlabs/rudder-server/commit/082b9f53a0394d014e7862963f92dcc275b8b685))
* linter fix unused method receiver ([#2486](https://github.com/rudderlabs/rudder-server/issues/2486)) ([7ae57b3](https://github.com/rudderlabs/rudder-server/commit/7ae57b3af6cf45930f0c97ea041cc0210bb6d038))
* linter fix: unused parameter should be replaced by underscore ([#2490](https://github.com/rudderlabs/rudder-server/issues/2490)) ([f1dfdab](https://github.com/rudderlabs/rudder-server/commit/f1dfdab48751fdcf8e1bcd1f105cacb8c126dec8))
* logger package ([#2477](https://github.com/rudderlabs/rudder-server/issues/2477)) ([19c08e2](https://github.com/rudderlabs/rudder-server/commit/19c08e2bf4ce294c54b22252d5d06a8071b73579))
* minor error message change ([#2557](https://github.com/rudderlabs/rudder-server/issues/2557)) ([a305aca](https://github.com/rudderlabs/rudder-server/commit/a305acaa0979bcce84ff60da7a80732a277d8e70))
* reduce the warehouse slave payload ([#2533](https://github.com/rudderlabs/rudder-server/issues/2533)) ([1013a93](https://github.com/rudderlabs/rudder-server/commit/1013a9312634e4673d6bc1f34a6a78e817a61c75))
* remove unused suite test files ([#2429](https://github.com/rudderlabs/rudder-server/issues/2429)) ([be670e1](https://github.com/rudderlabs/rudder-server/commit/be670e12ccd771ce89461765bcf19cb883475062))
* reverse proxy warehouse pending-events endpoint ([#2438](https://github.com/rudderlabs/rudder-server/issues/2438)) ([8199002](https://github.com/rudderlabs/rudder-server/commit/81990023948fcd90db425cebdd47b39af8e49284))
* **router:** include runtime information during event ordering errors ([#2421](https://github.com/rudderlabs/rudder-server/issues/2421)) ([12d3e59](https://github.com/rudderlabs/rudder-server/commit/12d3e59ab45f81108209d449581608aaf2c2e9ea))
* simplify migrations using go's embed fs ([#2535](https://github.com/rudderlabs/rudder-server/issues/2535)) ([41ea78e](https://github.com/rudderlabs/rudder-server/commit/41ea78e5151bc7d1846f027c87c702fb1e07b96e))
* skip json truncating chars ([#2491](https://github.com/rudderlabs/rudder-server/issues/2491)) ([e4fb710](https://github.com/rudderlabs/rudder-server/commit/e4fb7102ac7b7a8cb1fae63617651830ec194812))
* stats package ([#2489](https://github.com/rudderlabs/rudder-server/issues/2489)) ([c36b303](https://github.com/rudderlabs/rudder-server/commit/c36b303c43c46ff160af3e9fd5fcaa2cf9f1ece1))
* upgrade go dependencies with ([#2522](https://github.com/rudderlabs/rudder-server/issues/2522)) ([3147333](https://github.com/rudderlabs/rudder-server/commit/3147333f5e78351e916db6a25c2f05a5b43ec342))
* warehouse lint ([#2493](https://github.com/rudderlabs/rudder-server/issues/2493)) ([bb4f3d6](https://github.com/rudderlabs/rudder-server/commit/bb4f3d633bd5a9780db60415f8cd1ea59e28fcc5))
* **warehouse:** add coverage for warehouse configuration validations ([#2538](https://github.com/rudderlabs/rudder-server/issues/2538)) ([07dbe71](https://github.com/rudderlabs/rudder-server/commit/07dbe7137e2597b8b38006481925992b568d8f86))
* **warehouse:** added integration test for snowflake case-sensitive database ([#2501](https://github.com/rudderlabs/rudder-server/issues/2501)) ([cf661fd](https://github.com/rudderlabs/rudder-server/commit/cf661fddd30cc6615be3fe781c1944bf8b38da00))
* **warehouse:** bigquery handler restructuring ([#2551](https://github.com/rudderlabs/rudder-server/issues/2551)) ([cb6fc27](https://github.com/rudderlabs/rudder-server/commit/cb6fc27ab91117d836937fb8989e2967bcbdb6f3))
* **warehouse:** format warehouse queries ([#2540](https://github.com/rudderlabs/rudder-server/issues/2540)) ([9b944c9](https://github.com/rudderlabs/rudder-server/commit/9b944c91a5493171698f4f5af26ab760672497db))
* **warehouse:** integration test changes v3 ([#2426](https://github.com/rudderlabs/rudder-server/issues/2426)) ([4e98109](https://github.com/rudderlabs/rudder-server/commit/4e981091d07bf263240fd821d8beb1bdf9d8c011))
* **warehouse:** pump more test for warehouse module ([#2460](https://github.com/rudderlabs/rudder-server/issues/2460)) ([58671c1](https://github.com/rudderlabs/rudder-server/commit/58671c1637fd9e345e79208834b0bcc78924412e))
* **warehouse:** utility for staging table name and some refactoring ([#2529](https://github.com/rudderlabs/rudder-server/issues/2529)) ([079449c](https://github.com/rudderlabs/rudder-server/commit/079449cbff8b3831eeb98ff808d38b28b25e5223))
* **warehouse:** validate object storage credentials ([#2440](https://github.com/rudderlabs/rudder-server/issues/2440)) ([3d2d87e](https://github.com/rudderlabs/rudder-server/commit/3d2d87e705ce6f36cf90c0eddc1360b29f040b0f))
* **warehouse:** warehouse api to capture task run ID when calculating the pending uploads. ([#2435](https://github.com/rudderlabs/rudder-server/issues/2435)) ([d43705e](https://github.com/rudderlabs/rudder-server/commit/d43705e2cd0b0dc62a1613c70b36416eb566ff75))
* **warehouse:** warehouse retry uploads count ([#2275](https://github.com/rudderlabs/rudder-server/issues/2275)) ([212db1e](https://github.com/rudderlabs/rudder-server/commit/212db1e75cdd8c6137dd484f63d76be736f42e1a))

## [1.1.2](https://github.com/rudderlabs/rudder-server/compare/v1.1.1...v1.1.2) (2022-09-23)


### Bug Fixes

* snowflake identifier issue ([#2471](https://github.com/rudderlabs/rudder-server/issues/2471)) ([d4b2583](https://github.com/rudderlabs/rudder-server/commit/d4b2583a81104eb35b226b3606e178506897fab0))

## [1.1.1](https://github.com/rudderlabs/rudder-server/compare/v1.1.0...v1.1.1) (2022-09-15)


### Bug Fixes

* close http response body only if there is no error ([#2447](https://github.com/rudderlabs/rudder-server/issues/2447)) ([ef72aee](https://github.com/rudderlabs/rudder-server/commit/ef72aeea30ca478477339d4a7564d50bb2250ac7))

## [1.1.0](https://github.com/rudderlabs/rudder-server/compare/v1.0.2...v1.1.0) (2022-09-12)


### Features

* add support for sending custom payload to webhook source  ([#2315](https://github.com/rudderlabs/rudder-server/issues/2315)) ([8c0d811](https://github.com/rudderlabs/rudder-server/commit/8c0d811bc662fa9a422158988d3b3f0e1a6563c3))
* cpRouter Multitenant Support ([#2233](https://github.com/rudderlabs/rudder-server/issues/2233)) ([3c86dab](https://github.com/rudderlabs/rudder-server/commit/3c86dab822d9c71791577761db04b9b254588954))
* honour anonId only from header ([#2323](https://github.com/rudderlabs/rudder-server/issues/2323)) ([cbe74b6](https://github.com/rudderlabs/rudder-server/commit/cbe74b66a9b14d53d934d98d551908795b175848))
* improvements in rudder-sources integration ([#2366](https://github.com/rudderlabs/rudder-server/issues/2366)) ([54133d1](https://github.com/rudderlabs/rudder-server/commit/54133d1b67aa5e6f1493292d0b8820856527c5d1))
* introduce context, timeout and retries in jobsDB queries ([#2217](https://github.com/rudderlabs/rudder-server/issues/2217)) ([32b2f40](https://github.com/rudderlabs/rudder-server/commit/32b2f407c7309350fe9b8703741bba4f48875401))
* isolate destID in router ([#2369](https://github.com/rudderlabs/rudder-server/issues/2369)) ([0708615](https://github.com/rudderlabs/rudder-server/commit/0708615155cc388ef97071f06bdcbb7fee77c05b))
* **jobsdb:** thread safe addNewDSLoop ([#2356](https://github.com/rudderlabs/rudder-server/issues/2356)) ([8ef6c39](https://github.com/rudderlabs/rudder-server/commit/8ef6c39974aa7443017547e7e5c9de85ef9f7a78))
* perform ADD_DS operation in a single transaction ([#2324](https://github.com/rudderlabs/rudder-server/issues/2324)) ([7ee2d11](https://github.com/rudderlabs/rudder-server/commit/7ee2d1140f377f31f25a9a441e3964998eddbd5c))
* thread safe Job Storage ([#2403](https://github.com/rudderlabs/rudder-server/issues/2403)) ([a123b10](https://github.com/rudderlabs/rudder-server/commit/a123b10925425a813d35cacfa6985789603a6771))


### Bug Fixes

* add trailing slash for licensing link ([ca00c32](https://github.com/rudderlabs/rudder-server/commit/ca00c32d773bec0f979aa7373662c814347612f3))
* add www and trailing slash to RS links ([7574509](https://github.com/rudderlabs/rudder-server/commit/757450976830fd371adb4bcd15b24f4052b660b9))
* safe webhook concurrent map access ([#2389](https://github.com/rudderlabs/rudder-server/issues/2389)) ([b72f6be](https://github.com/rudderlabs/rudder-server/commit/b72f6bef74c9175c64873a9d9ecdb25bef9e815d))
* use jsoniter when unmarshaling to avoid perfromance issues ([#2381](https://github.com/rudderlabs/rudder-server/issues/2381)) ([35ad8e4](https://github.com/rudderlabs/rudder-server/commit/35ad8e40078f353335a6612d32cdb9fe2d61f07f))


### Miscellaneous

* add token type for success message ([#2408](https://github.com/rudderlabs/rudder-server/issues/2408)) ([92600fd](https://github.com/rudderlabs/rudder-server/commit/92600fda0892074e962b01c40061f1df00670bf8))
* added metrics to track failed DS backup ([#2370](https://github.com/rudderlabs/rudder-server/issues/2370)) ([1d3cd42](https://github.com/rudderlabs/rudder-server/commit/1d3cd428d8579355a8a719e6746fb23816741338))
* change proto message names ([#2394](https://github.com/rudderlabs/rudder-server/issues/2394)) ([689edd6](https://github.com/rudderlabs/rudder-server/commit/689edd6a61c34acb771940960803cb786ab6af17))
* disable parallel test execution and refactor jobsdb tests ([#2410](https://github.com/rudderlabs/rudder-server/issues/2410)) ([3bd27ee](https://github.com/rudderlabs/rudder-server/commit/3bd27ee0ab1352a55d9d9e4f521927d313bd862f))
* fix cache bug ([#2412](https://github.com/rudderlabs/rudder-server/issues/2412)) ([4f83ba7](https://github.com/rudderlabs/rudder-server/commit/4f83ba7c9ec17b67871471e8d2e0948145cecd89))
* fix for TestNewForDeployment test ([#2425](https://github.com/rudderlabs/rudder-server/issues/2425)) ([1c4a36d](https://github.com/rudderlabs/rudder-server/commit/1c4a36d1a6034119b5f89f77c33c5ae0b98d86bb))
* log improvements ([#2365](https://github.com/rudderlabs/rudder-server/issues/2365)) ([95a24ca](https://github.com/rudderlabs/rudder-server/commit/95a24ca9fa841edd98faba4cc6f877e89e73d4f0))
* migrate small tables ([#2327](https://github.com/rudderlabs/rudder-server/issues/2327)) ([1ca1faa](https://github.com/rudderlabs/rudder-server/commit/1ca1faa4b70852460b33fcd7b2a1770e956f44ab))
* modified regulation-worker response code handling from 404 to 204, when no job is available ([#2422](https://github.com/rudderlabs/rudder-server/issues/2422)) ([44e8553](https://github.com/rudderlabs/rudder-server/commit/44e85538cb64fbbc3d0fd4ad98ce9572b998793a))
* **router:** include original client creation error when circuit breaker is open ([#2373](https://github.com/rudderlabs/rudder-server/issues/2373)) ([4d8a9bc](https://github.com/rudderlabs/rudder-server/commit/4d8a9bcfa78179753fd837644e8680579fe3b596))
* **router:** new event ordering algorithm with proper aborted job limiting ([#2344](https://github.com/rudderlabs/rudder-server/issues/2344)) ([097c61b](https://github.com/rudderlabs/rudder-server/commit/097c61bafd041a87060da4ec27ecb39c8efa94ec))
* skip double mutex unlock ([#2415](https://github.com/rudderlabs/rudder-server/issues/2415)) ([366e1b9](https://github.com/rudderlabs/rudder-server/commit/366e1b9dfed6041f2e00d764dd225fb16f5cecee))
* upgrade golangci and linting fixes ([#2347](https://github.com/rudderlabs/rudder-server/issues/2347)) ([6348406](https://github.com/rudderlabs/rudder-server/commit/6348406e4432322021139fc97eeadb106810703c))
* use generics for contains function ([#2396](https://github.com/rudderlabs/rudder-server/issues/2396)) ([2134c54](https://github.com/rudderlabs/rudder-server/commit/2134c54d1b10fe40a15abeac153f15982b0509ad))
* use right id to allocate worker ([#2399](https://github.com/rudderlabs/rudder-server/issues/2399)) ([312a301](https://github.com/rudderlabs/rudder-server/commit/312a3015b150e4bfb54ece2356232299990e2b79))
* using go test ([#2411](https://github.com/rudderlabs/rudder-server/issues/2411)) ([7eb62d9](https://github.com/rudderlabs/rudder-server/commit/7eb62d99718e0c7ce326a4f765022ea6cf87c0ec))
* **warehouse:** remove tokens from logs for redshift and snowflake ([#2359](https://github.com/rudderlabs/rudder-server/issues/2359)) ([7409c56](https://github.com/rudderlabs/rudder-server/commit/7409c56695719dbe71097f8aa891910305698e68))
* **warehouse:** skip warehouse snowflake test ([#2404](https://github.com/rudderlabs/rudder-server/issues/2404)) ([09bc408](https://github.com/rudderlabs/rudder-server/commit/09bc4088fb24a1a87aae6b02f1893b29af115750))
* **warehouse:** unnecessary join in fetch schema for postgres and snowflake ([#2360](https://github.com/rudderlabs/rudder-server/issues/2360)) ([2de0d68](https://github.com/rudderlabs/rudder-server/commit/2de0d684b9cef139c435c40762991d44bc64241e))

## [1.0.2](https://github.com/rudderlabs/rudder-server/compare/v1.0.0...v1.0.2) (2022-08-25)


### Bug Fixes

* **jobsdb:** report correct table count metrics from gateway writer ([#2333](https://github.com/rudderlabs/rudder-server/issues/2333)) ([bb445a5](https://github.com/rudderlabs/rudder-server/commit/bb445a56e086bf95e0a6c3188b19b0b93332b06b))
* release-please behaviour ([33d1dec](https://github.com/rudderlabs/rudder-server/commit/33d1dec23b325c5f51f0daea4bdc440d31e2a2fb))
* remove anti pattern issues ([#2335](https://github.com/rudderlabs/rudder-server/issues/2335)) ([7468709](https://github.com/rudderlabs/rudder-server/commit/74687090ce0fbdcad2e529b4dd65bc126810dfe2))
* **router:** event ordering algorithm with proper aborted job limiting support ([#2329](https://github.com/rudderlabs/rudder-server/issues/2329)) ([c6f8173](https://github.com/rudderlabs/rudder-server/commit/c6f8173a54ae165b321e99af47b2028761593e0e))
* **router:** trying to stop the router before the generatorLoop is started causes router to hang ([#2321](https://github.com/rudderlabs/rudder-server/issues/2321)) ([cbaef78](https://github.com/rudderlabs/rudder-server/commit/cbaef78b1335a6702b9fcf231fc27eda60d45f80))
* **warehouse:** added initialization for datalake ([#2332](https://github.com/rudderlabs/rudder-server/issues/2332)) ([8fe1bf9](https://github.com/rudderlabs/rudder-server/commit/8fe1bf99404760b51810901202a7156e9df8d2d9))
* **warehouse:** upload validations should happen when validator is set ([#2348](https://github.com/rudderlabs/rudder-server/issues/2348)) ([f0a6416](https://github.com/rudderlabs/rudder-server/commit/f0a6416f7c4bcad071af82f8f574e2b5d7061f7a))


### Miscellaneous

* fix lint errors in test ([#2352](https://github.com/rudderlabs/rudder-server/issues/2352)) ([d67ef3a](https://github.com/rudderlabs/rudder-server/commit/d67ef3a7e57438810ba0989a29b62ddbfb864d33))
* fix misspell ([c5d5060](https://github.com/rudderlabs/rudder-server/commit/c5d5060d31e9a3701b18a24187875aae88c3ab2f))
* include all supported pr types in changelog ([#2339](https://github.com/rudderlabs/rudder-server/issues/2339)) ([c074298](https://github.com/rudderlabs/rudder-server/commit/c074298dc4bd6ed118bfb39d74ffca95baecb73d))
* introduce go report card ([#2320](https://github.com/rudderlabs/rudder-server/issues/2320)) ([578de21](https://github.com/rudderlabs/rudder-server/commit/578de21fbb7383f39a819a37c59934ce931232e5))
* remove build tag from test ([#2350](https://github.com/rudderlabs/rudder-server/issues/2350)) ([cf6d629](https://github.com/rudderlabs/rudder-server/commit/cf6d629da762ccbee8b75bdc2a067bc8a901d463))
* remove build tags from tests ([#2346](https://github.com/rudderlabs/rudder-server/issues/2346)) ([16cc643](https://github.com/rudderlabs/rudder-server/commit/16cc6433d20e0966d5f3c303ee3f58ad1649af92))
* skip v1.0.1 release ([d65658d](https://github.com/rudderlabs/rudder-server/commit/d65658d9f35c8ce57f885cf5691e1b7e3a1e14f9))
* upgrade actions runner to ubuntu 20.04 ([#2326](https://github.com/rudderlabs/rudder-server/issues/2326)) ([8c970f6](https://github.com/rudderlabs/rudder-server/commit/8c970f6dce64490cdb329c53fc4505309e36b6bf))
* upgrade GO version to 1.18 ([#2328](https://github.com/rudderlabs/rudder-server/issues/2328)) ([edde758](https://github.com/rudderlabs/rudder-server/commit/edde7588af2880cf85c010e7848f4cffe56999da))
* **warehouse:** update errorMap for deltalake partition query ([#2334](https://github.com/rudderlabs/rudder-server/issues/2334)) ([e011726](https://github.com/rudderlabs/rudder-server/commit/e0117268aa350d05b7a8fbadce444340ae79cebf))

## [1.0.0](https://github.com/rudderlabs/rudder-server/compare/v0.2.0...v1.0.0) (2022-08-19)


### Features

* backend config namespace support ([#2232](https://github.com/rudderlabs/rudder-server/issues/2232)) ([30da9ec](https://github.com/rudderlabs/rudder-server/commit/30da9eca83d8ece123d35467ece02ffb5cefe134))
* **core:** secure customer s3 bucket access for backups using cross-account role ([#2250](https://github.com/rudderlabs/rudder-server/issues/2250)) ([964c2d9](https://github.com/rudderlabs/rudder-server/commit/964c2d92a64875566f4cb6e71bc515ab71771ff9))
* **destination:** onboarding Lambda destination ([#2229](https://github.com/rudderlabs/rudder-server/issues/2229)) ([581aef4](https://github.com/rudderlabs/rudder-server/commit/581aef4bc02c06d99a7f1f637d150391bb294988))
* introduce retention for datasets ([#2214](https://github.com/rudderlabs/rudder-server/issues/2214)) ([beb7be8](https://github.com/rudderlabs/rudder-server/commit/beb7be8d56ad388de1dbd7954cd1f94bdf6acba8))
* minor changes for namespace config endpoint ([#2307](https://github.com/rudderlabs/rudder-server/issues/2307)) ([8c5c2bc](https://github.com/rudderlabs/rudder-server/commit/8c5c2bcbc090c7b3560d8ea1a7258d3844416af3))
* **processor:** filter unsupported messages (type & event fields) ([#2211](https://github.com/rudderlabs/rudder-server/issues/2211)) ([e701950](https://github.com/rudderlabs/rudder-server/commit/e70195060db44e06408a463fd9edb095690799fb))
* update namespace endpoint according to the latest changes ([#2269](https://github.com/rudderlabs/rudder-server/issues/2269)) ([eb67dca](https://github.com/rudderlabs/rudder-server/commit/eb67dca0e808d4932b4aee8bce60edb90865363c))
* use different http client timeouts for different components ([#2300](https://github.com/rudderlabs/rudder-server/issues/2300)) ([9dc3d48](https://github.com/rudderlabs/rudder-server/commit/9dc3d48f5994418a527f632a182ff00237440004))
* **warehouse:** handle bucket config change ([#2084](https://github.com/rudderlabs/rudder-server/issues/2084)) ([7f83f0b](https://github.com/rudderlabs/rudder-server/commit/7f83f0b12c479fe17be97457c35afa5a6d0dfef5))


### Bug Fixes

* awsutils to support secretAccessKey ([#2306](https://github.com/rudderlabs/rudder-server/issues/2306)) ([801355e](https://github.com/rudderlabs/rudder-server/commit/801355ee5c8c5355a2cab241ff209387d0829a3c))
* backend config auth ([#2259](https://github.com/rudderlabs/rudder-server/issues/2259)) ([4c014a0](https://github.com/rudderlabs/rudder-server/commit/4c014a092cd9a4b5dfd26fa6d79c70a6c86a943a))
* backend config refactoring ([#2200](https://github.com/rudderlabs/rudder-server/issues/2200)) ([e242c7d](https://github.com/rudderlabs/rudder-server/commit/e242c7d5d94ecc903f2565639a1b43b4a3d31ffa))
* **core:** configSubscriber lock, router_status_events count ([#2181](https://github.com/rudderlabs/rudder-server/issues/2181)) ([3c89b96](https://github.com/rudderlabs/rudder-server/commit/3c89b96523fe1e4af701a20b2fdca9ab73adced7))
* **core:** order inserts(updates) to avoid deadlocks ([#2167](https://github.com/rudderlabs/rudder-server/issues/2167)) ([28c8872](https://github.com/rudderlabs/rudder-server/commit/28c8872c4d4ac04397470379ba1e64aa0396329f))
* **destination:** oauth expired secret type change to json.RawMessage from string ([#2236](https://github.com/rudderlabs/rudder-server/issues/2236)) ([b001747](https://github.com/rudderlabs/rudder-server/commit/b00174723355eeb8c352f66f46ef6121876c661e))
* **destination:** transformer proxy respond with timeout for slow or unresponsive dests. ([#2258](https://github.com/rudderlabs/rudder-server/issues/2258)) ([c592462](https://github.com/rudderlabs/rudder-server/commit/c592462d48b949c7d2c813ec4d77d7c7fb843a8c))
* dockerfile issues related to scripts ([#2298](https://github.com/rudderlabs/rudder-server/issues/2298)) ([7348cb2](https://github.com/rudderlabs/rudder-server/commit/7348cb210f9c0b2eb60464da52ba0ba466937f03))
* fetch filemanagers timeout from config instead of registering ([#2213](https://github.com/rudderlabs/rudder-server/issues/2213)) ([b764798](https://github.com/rudderlabs/rudder-server/commit/b764798caa531dc07a9d7ecebaf15adfeb78a8cf))
* **gateway:** make gateway user logic synonymous to proxy logic ([#2205](https://github.com/rudderlabs/rudder-server/issues/2205)) ([8c889ae](https://github.com/rudderlabs/rudder-server/commit/8c889aefc8123b3b85016f0e6051c0463f24933a))
* group errors swallowed + honouring ctx ([#2309](https://github.com/rudderlabs/rudder-server/issues/2309)) ([ae53e6e](https://github.com/rudderlabs/rudder-server/commit/ae53e6e642ff9780ed7fc795d35984eaba55ed41))
* **jobsdb:** fix ANALYSE for Negative Indices during internal migration ([#2192](https://github.com/rudderlabs/rudder-server/issues/2192)) ([69ae857](https://github.com/rudderlabs/rudder-server/commit/69ae857639e31e7faf540a3c77fa203a15f9f041))
* multi_tenant_test.go improvements ([#2247](https://github.com/rudderlabs/rudder-server/issues/2247)) ([b644468](https://github.com/rudderlabs/rudder-server/commit/b644468a7418e8e51814338a9e776cd578272404))
* only tag images with `:latest` if they are part of a release ([#2174](https://github.com/rudderlabs/rudder-server/issues/2174)) ([b8c5353](https://github.com/rudderlabs/rudder-server/commit/b8c5353e60be9c7d9cad4b9d32de5ecf74150fe0))
* parse JSON error field as a string ([#2246](https://github.com/rudderlabs/rudder-server/issues/2246)) ([fbb9b62](https://github.com/rudderlabs/rudder-server/commit/fbb9b6291cb6449480f1c5a927fbf73bb101106c))
* reinstate bugsnag notifications ([#2265](https://github.com/rudderlabs/rudder-server/issues/2265)) ([781862c](https://github.com/rudderlabs/rudder-server/commit/781862cca5e8fe7d3a549e3aed62eec2fd03b79b))
* restore / endpoint ([#2237](https://github.com/rudderlabs/rudder-server/issues/2237)) ([2316604](https://github.com/rudderlabs/rudder-server/commit/23166042b7f20fbdde0a5a414673f57aca6f3608))
* **router:** handle transformer in/out inconsistencies ([#2276](https://github.com/rudderlabs/rudder-server/issues/2276)) ([ecca8ec](https://github.com/rudderlabs/rudder-server/commit/ecca8ec91038aa48f4fce0e9cc603ac792a2e258))
* stream manager logging format string ([#2263](https://github.com/rudderlabs/rudder-server/issues/2263)) ([5aea319](https://github.com/rudderlabs/rudder-server/commit/5aea3192c32cfc3689ab1c7757ab4a2669be93b3))
* **warehouse:** marshall pg_notifier_queue payload during the time of inserting the data ([#2243](https://github.com/rudderlabs/rudder-server/issues/2243)) ([a3d1632](https://github.com/rudderlabs/rudder-server/commit/a3d1632a92d8bc456d9c74fc607d7bcd62e784cc))
* **warehouse:** reset priority if earlier upload is already in progress ([b9e2674](https://github.com/rudderlabs/rudder-server/commit/b9e26741d2262eebfcae7a33071f4c1a2ec15d5a))
* **warehouse:** support skipping escaping of reserved keywords ([#2115](https://github.com/rudderlabs/rudder-server/issues/2115)) ([2b4425a](https://github.com/rudderlabs/rudder-server/commit/2b4425ae53fc8ea4ef69f5e0921ccd4fa0c46a72))
* **warehouse:** use correct config for destination name ([#2221](https://github.com/rudderlabs/rudder-server/issues/2221)) ([666654e](https://github.com/rudderlabs/rudder-server/commit/666654e35b64af625111c7c5d809a5e4199efa0c))
* **warehouse:** use global config for parquet patallel writers ([#2184](https://github.com/rudderlabs/rudder-server/issues/2184)) ([54091ed](https://github.com/rudderlabs/rudder-server/commit/54091ed987135a7febf384fb6382bccdd856fafe))


### Miscellaneous Chores

* prepare v1 release ([040b734](https://github.com/rudderlabs/rudder-server/commit/040b734aa178eedb26f7ed9f21d324efac69e2ab))

## [0.2.0](https://github.com/rudderlabs/rudder-server/compare/v0.1.11...v0.2.0) (2022-07-06)


### Features

* **core:** add support for managing failed records in rsources.JobService ([#2087](https://github.com/rudderlabs/rudder-server/issues/2087)) ([c22541c](https://github.com/rudderlabs/rudder-server/commit/c22541cbe248efe76c184bb426ad18c78f007588))
* **core:** introduce new failed-records endpoint ([#2120](https://github.com/rudderlabs/rudder-server/issues/2120)) ([70cbdcd](https://github.com/rudderlabs/rudder-server/commit/70cbdcdbd6ea10bd4c0269f5fa86d471d03c1cb3))
* **destination:** putting support for AVRO in Kafka. ([#2042](https://github.com/rudderlabs/rudder-server/issues/2042)) ([b9677a8](https://github.com/rudderlabs/rudder-server/commit/b9677a8858046eec2856c0365520a21778c8913f))
* expose robots.txt to disable crawling ([#2090](https://github.com/rudderlabs/rudder-server/issues/2090)) ([506e9aa](https://github.com/rudderlabs/rudder-server/commit/506e9aaf251fec44c723806a012ef3b8faec7b69))
* **warehouse:** enable postgres query execution ([#2106](https://github.com/rudderlabs/rudder-server/issues/2106)) ([66a8846](https://github.com/rudderlabs/rudder-server/commit/66a8846cf67d9ace6671ba6ca7cbf07674073de5))


### Bug Fixes

* calculate consistent tagStr cache keys in stats ([#2108](https://github.com/rudderlabs/rudder-server/issues/2108)) ([fea8e30](https://github.com/rudderlabs/rudder-server/commit/fea8e307db1b2091808ca578686bc3c7f9ca36c8))
* kafka multiple hosts ([#2103](https://github.com/rudderlabs/rudder-server/issues/2103)) ([30ee189](https://github.com/rudderlabs/rudder-server/commit/30ee189c8d3f89c0a86f475e085b6110ad3e348e))
* make sure jobsdb is started when using the replay feature ([#2071](https://github.com/rudderlabs/rudder-server/issues/2071)) ([b64a37f](https://github.com/rudderlabs/rudder-server/commit/b64a37fd7209317b3928df0dba9da7092bc8af06))
* **multi-tenant:** removed unused mock calls ([#2073](https://github.com/rudderlabs/rudder-server/issues/2073)) ([7e33ede](https://github.com/rudderlabs/rudder-server/commit/7e33edeff55a26bcd4eb489bf71df9453995bd9c))
* **processor:** include test for sources fields in transform event metadata ([#2143](https://github.com/rudderlabs/rudder-server/issues/2143)) ([5a0f854](https://github.com/rudderlabs/rudder-server/commit/5a0f854d9e4ccbe12a5ec2faf093d30695362e0b))
* properly start a new badgerdb transaction on ErrTxnTooBig ([#2061](https://github.com/rudderlabs/rudder-server/issues/2061)) ([ea839f4](https://github.com/rudderlabs/rudder-server/commit/ea839f446856890d3c61c9b127a0e5046a95276d))
* removed the output of goRoutine count from the HTTP GET / of the server ([#2079](https://github.com/rudderlabs/rudder-server/issues/2079)) ([ca6450b](https://github.com/rudderlabs/rudder-server/commit/ca6450be226369bce188911f3b172d105ad86e8d))
* update failedJobIDMap after draining a job in router ([#2065](https://github.com/rudderlabs/rudder-server/issues/2065)) ([19d1e3d](https://github.com/rudderlabs/rudder-server/commit/19d1e3d0ef80c9255dd1ce928e43aa259d2354e3))
* use a writer jobsdb for writing to gw tables during replay ([#2086](https://github.com/rudderlabs/rudder-server/issues/2086)) ([bad7dea](https://github.com/rudderlabs/rudder-server/commit/bad7dea0e0121cb85a57590b3fdce16be5d687c3))
* **warehouse:** close connections after validation steps ([#2122](https://github.com/rudderlabs/rudder-server/issues/2122)) ([6491d65](https://github.com/rudderlabs/rudder-server/commit/6491d65aa64a761dbff26eded370e3a7026dc06c))


### Miscellaneous Chores

* change release to 0.2.0 ([3cd36f4](https://github.com/rudderlabs/rudder-server/commit/3cd36f46ae5de7b3c6a71d3e259fcb5a47fbb1ba))

## [0.1.11](https://github.com/rudderlabs/rudder-server/compare/v0.1.10...v0.1.11) (2022-06-16)


### Features

* **core:** pub-sub for sources jobs stats in a multi-tenant scenario ([#2022](https://github.com/rudderlabs/rudder-server/issues/2022)) ([81d01ce](https://github.com/rudderlabs/rudder-server/commit/81d01ced855cc6f939dcb3f8ef6c930793e10078))
* integration tags ([#2053](https://github.com/rudderlabs/rudder-server/issues/2053)) ([3ad96b4](https://github.com/rudderlabs/rudder-server/commit/3ad96b47404e897ca641929a22b8dfbb529b3f26))


### Bug Fixes

* **jobsdb:** use transaction instead of previous prepared statement for executing ANALYZE ([#2054](https://github.com/rudderlabs/rudder-server/issues/2054)) ([ef01b16](https://github.com/rudderlabs/rudder-server/commit/ef01b16b5e79ee0705c8b4ced57770ab712837dc))

## 0.1.10 (2022-06-14)


### Features

* calculate aggregated pending_events_count metrics for all workspaces ([#1858](https://github.com/rudderlabs/rudder-server/issues/1858)) ([f16a239](https://github.com/rudderlabs/rudder-server/commit/f16a2399720a0209982742b5430dd50a3fcf04fa))
* capture rudder-sources job statistics ([#1949](https://github.com/rudderlabs/rudder-server/issues/1949)) ([d14deba](https://github.com/rudderlabs/rudder-server/commit/d14debaa1112fe71db63ba2490c406661bfa29b8))
* Checks checksum written to the destination ssl folder, rewrite only if checksum changes ([214e774](https://github.com/rudderlabs/rudder-server/commit/214e774b0b3c8f76ace375a06c88ba8e479f827e))
* Checks checksum written to the destination ssl folder, rewrite only if checksum changes ([57f73e8](https://github.com/rudderlabs/rudder-server/commit/57f73e805843dad196f9e1fac3973f4904baf275))
* **core:** add support for transient sources ([#1869](https://github.com/rudderlabs/rudder-server/issues/1869)) ([049b015](https://github.com/rudderlabs/rudder-server/commit/049b01594f17c9be98ab792944c0d72bcaa6ac03))
* **core:** default rsources.JobService implementation ([#1938](https://github.com/rudderlabs/rudder-server/issues/1938)) ([b08bdee](https://github.com/rudderlabs/rudder-server/commit/b08bdee277e0a55c4f4e56228f4ae656a1ec8006))
* **core:** updating enterprise commit with changes related reporting service ([#2035](https://github.com/rudderlabs/rudder-server/issues/2035)) ([e94d313](https://github.com/rudderlabs/rudder-server/commit/e94d3139d9571d19ab520917ad978a33d42de17d))
* enable timeouts for google destinations ([#1857](https://github.com/rudderlabs/rudder-server/issues/1857)) ([31b64d7](https://github.com/rudderlabs/rudder-server/commit/31b64d7205ef9faa5b9457e8847a567e43c23a6c))
* gateway back pressure mechanism implementation ([#1847](https://github.com/rudderlabs/rudder-server/issues/1847)) ([c9b6f02](https://github.com/rudderlabs/rudder-server/commit/c9b6f02a42bc69aae54d44151892a990fa210fec))
* **gateway:** introduce /job-status endpoint ([#1917](https://github.com/rudderlabs/rudder-server/issues/1917)) ([688cf1e](https://github.com/rudderlabs/rudder-server/commit/688cf1ed1cf2cd6710522fe8a870b3132cfd1376))
* google sheets batching support ([#1764](https://github.com/rudderlabs/rudder-server/issues/1764)) ([497b1d9](https://github.com/rudderlabs/rudder-server/commit/497b1d9a5eeee46ee41e19b37e4ce799e41bc5dc))
* **jobsdb:** made backup related config hot-reloadable ([#1844](https://github.com/rudderlabs/rudder-server/issues/1844)) ([5f69442](https://github.com/rudderlabs/rudder-server/commit/5f69442a09342826edc8260c193ecf72c00d2716))
* **jobsdb:** support limiting jobs' pickup based on total payload size ([#1884](https://github.com/rudderlabs/rudder-server/issues/1884)) ([699727f](https://github.com/rudderlabs/rudder-server/commit/699727f3c1a66899b84afd84f8b71389d92480be))
* kafka client ([#1875](https://github.com/rudderlabs/rudder-server/issues/1875)) ([f900211](https://github.com/rudderlabs/rudder-server/commit/f900211d56cb578152940922e18f088269b40cfd))
* kafka publishTime stat ([#2008](https://github.com/rudderlabs/rudder-server/issues/2008)) ([01454ad](https://github.com/rudderlabs/rudder-server/commit/01454ad3f10722e2b16e2a17d2cc503a6f7a61a8))
* more kafka stats ([#2013](https://github.com/rudderlabs/rudder-server/issues/2013)) ([c2379c1](https://github.com/rudderlabs/rudder-server/commit/c2379c144881a8e8dea03eb981c2ed248fb58772))
* **multi-tenant:** add mode provider in docker-compose file ([#1931](https://github.com/rudderlabs/rudder-server/issues/1931)) ([a81bb0a](https://github.com/rudderlabs/rudder-server/commit/a81bb0aaff4a1e339168f7bd36dd9fc70c36cad4))
* **multi-tenant:** cluster manager gateway int ([#1943](https://github.com/rudderlabs/rudder-server/issues/1943)) ([1f2ca4d](https://github.com/rudderlabs/rudder-server/commit/1f2ca4d23d0ec58d4124b29f21f8059f6169a251))
* **multi-tenant:** etcd provider and config backend updates ([#1839](https://github.com/rudderlabs/rudder-server/issues/1839)) ([6985721](https://github.com/rudderlabs/rudder-server/commit/69857216e8b736d2924a761a8eef578edce8d40e))
* **multi-tenant:** introduce deployment types, enabling multitenant with etcd ([#1882](https://github.com/rudderlabs/rudder-server/issues/1882)) ([6c04f99](https://github.com/rudderlabs/rudder-server/commit/6c04f9913e19d68ff5cd3fbb720ee1e7568faf76))
* **multi-tenant:** multitenant support for embedded app ([#2018](https://github.com/rudderlabs/rudder-server/issues/2018)) ([8ea4ff6](https://github.com/rudderlabs/rudder-server/commit/8ea4ff6ea1546326ccf1ff41b17e37ed6df1a47e))
* **multi-tenant:** use cached backend config ([#1996](https://github.com/rudderlabs/rudder-server/issues/1996)) ([8f1cc8b](https://github.com/rudderlabs/rudder-server/commit/8f1cc8b2e3986f8f82609bd2fc51d1946db8289d))
* **router:** enable batching config at destType level. ([#1902](https://github.com/rudderlabs/rudder-server/issues/1902)) ([d69d489](https://github.com/rudderlabs/rudder-server/commit/d69d4892ac26397c612d269fc67495dafc336dc5))
* **router:** use a circuit breaker while producing custom destination clients ([#2016](https://github.com/rudderlabs/rudder-server/issues/2016)) ([235f3c2](https://github.com/rudderlabs/rudder-server/commit/235f3c2333c431956c65ea64d0dc622929792714))
* stats for skipped messages on kafka destinations ([#1934](https://github.com/rudderlabs/rudder-server/issues/1934)) ([b58c7e9](https://github.com/rudderlabs/rudder-server/commit/b58c7e94f6f0ace053a385e46d5aade4b750422f))
* use new client for kafkamanager to support timeouts ([#1920](https://github.com/rudderlabs/rudder-server/issues/1920)) ([82db596](https://github.com/rudderlabs/rudder-server/commit/82db5965a1051065c2ce8e3f1b1512e98d2ad0e4))
* **warehouse:** added metrics for capturing stats in warehouse scheduling ([d2868c7](https://github.com/rudderlabs/rudder-server/commit/d2868c732b198b44f8827a6aa2c1def0f430ab9e))
* **warehouse:** added support for deltalake partition and external location support. ([#1914](https://github.com/rudderlabs/rudder-server/issues/1914)) ([7d85221](https://github.com/rudderlabs/rudder-server/commit/7d85221f71065e4d2654f9d15160d19307986779))
* **warehouse:** added support for multi retry admin api ([#1889](https://github.com/rudderlabs/rudder-server/issues/1889)) ([230473b](https://github.com/rudderlabs/rudder-server/commit/230473b45ba02b878581eef760eef097a384470d))
* **warehouse:** configurable timewindow layout for gcs datalake ([#2015](https://github.com/rudderlabs/rudder-server/issues/2015)) ([931c5fc](https://github.com/rudderlabs/rudder-server/commit/931c5fc6c2b4d20cef645810f8a47de76f65c756))
* **warehouse:** json column support for warehouse destinations bq,postgres,snowlake,rs ([#1897](https://github.com/rudderlabs/rudder-server/issues/1897)) ([2f877f7](https://github.com/rudderlabs/rudder-server/commit/2f877f7815539a79305f4a3fa8ecd1fc4fcb9236))


### Bug Fixes

* `pre_drop` table pileup issue ([#1799](https://github.com/rudderlabs/rudder-server/issues/1799)) ([e301b56](https://github.com/rudderlabs/rudder-server/commit/e301b56a80d1e7643e45cb92db1df48a34905d65))
* added http client timeout ([#1873](https://github.com/rudderlabs/rudder-server/issues/1873)) ([83f8041](https://github.com/rudderlabs/rudder-server/commit/83f8041b2c35ce1aa0035038972bda5366459638))
* added http client timeout in processor transformer ([#1887](https://github.com/rudderlabs/rudder-server/issues/1887)) ([7028f15](https://github.com/rudderlabs/rudder-server/commit/7028f15dbbdd84ca2b76f59c9cf0e2f931840793))
* admin status handlers data race ([#1838](https://github.com/rudderlabs/rudder-server/issues/1838)) ([d4bdb5c](https://github.com/rudderlabs/rudder-server/commit/d4bdb5c85bc2ffac22da876e53f099cb2850bb2b))
* disable bq dedup by default ([#1855](https://github.com/rudderlabs/rudder-server/issues/1855)) ([8c05b37](https://github.com/rudderlabs/rudder-server/commit/8c05b3789e6538c6ec0ed464de7be4b2fe08ee90))
* disable creation of views when dedup is enabled in BQ ([#1885](https://github.com/rudderlabs/rudder-server/issues/1885)) ([414551d](https://github.com/rudderlabs/rudder-server/commit/414551d8511b6305881ac260d5acdea675269548))
* disable stash backup if master Backup is disabled. ([#1874](https://github.com/rudderlabs/rudder-server/issues/1874)) ([ea9921d](https://github.com/rudderlabs/rudder-server/commit/ea9921dc2fe4036d23eb4f38e8444179b3313cdb))
* disable support for Google Developers Console client_credentials.json file ([#2001](https://github.com/rudderlabs/rudder-server/issues/2001)) ([ef83509](https://github.com/rudderlabs/rudder-server/commit/ef83509e33dbdf9a0112c262781e351186dd73cb))
* do not skip stash aborting jobs if backup is disabled ([#2003](https://github.com/rudderlabs/rudder-server/issues/2003)) ([498bd93](https://github.com/rudderlabs/rudder-server/commit/498bd9352f4fd074b6ba701880a982fb5258ac45))
* enabling earlier usage of stats in other components ([#1937](https://github.com/rudderlabs/rudder-server/issues/1937)) ([b71c93d](https://github.com/rudderlabs/rudder-server/commit/b71c93ddf16650571913bf55848128af0bb35bd9))
* EventBus memory issue with slow subscribers ([#1802](https://github.com/rudderlabs/rudder-server/issues/1802)) ([d6b85c1](https://github.com/rudderlabs/rudder-server/commit/d6b85c1f980050558e586f46d6b7d7f256551315))
* execute ANALYZE after completing batch jobsdb operations ([#1800](https://github.com/rudderlabs/rudder-server/issues/1800)) ([db951aa](https://github.com/rudderlabs/rudder-server/commit/db951aaedeb37d4103b47395bafc0b17ec9b1339))
* fix repetitive bugsnag alert for a single crash ([#1928](https://github.com/rudderlabs/rudder-server/issues/1928)) ([0653956](https://github.com/rudderlabs/rudder-server/commit/06539564714f288653e4623594c64913b026afe0))
* Force set lower version during pg notifier sql migration ([#1907](https://github.com/rudderlabs/rudder-server/issues/1907)) ([151e308](https://github.com/rudderlabs/rudder-server/commit/151e308f88b1d50e2468c9702029bc1b461ffdcc))
* Force set lower version during pg notifier sql migration ([#1907](https://github.com/rudderlabs/rudder-server/issues/1907)) ([#1908](https://github.com/rudderlabs/rudder-server/issues/1908)) ([a54bc45](https://github.com/rudderlabs/rudder-server/commit/a54bc452f0f6434fd49a03cfe69ab9af33b3a568))
* **gateway:** getUsersPayload optimizations ([#2040](https://github.com/rudderlabs/rudder-server/issues/2040)) ([f48693e](https://github.com/rudderlabs/rudder-server/commit/f48693ed4cfbe61d612402906d2769a2f1958dae))
* install ginkgo V2 cli ([ee904a4](https://github.com/rudderlabs/rudder-server/commit/ee904a42e49dbf39680010c6d20725b4b54a04b9))
* Jobsdb migration bug ([#1785](https://github.com/rudderlabs/rudder-server/issues/1785)) ([b091116](https://github.com/rudderlabs/rudder-server/commit/b09111653daae69825678d6fc4bd631a1cf2be5d))
* **jobsdb:** mark MIGRATE_COPY done and POST_MIGRATE_DS_OP start atomically ([#1999](https://github.com/rudderlabs/rudder-server/issues/1999)) ([0ef882f](https://github.com/rudderlabs/rudder-server/commit/0ef882f10c61e40c658b830635ed872e3bc786e8))
* **jobsdb:** sanitize jsonb values before inserting them to the database ([#1963](https://github.com/rudderlabs/rudder-server/issues/1963)) ([c74df14](https://github.com/rudderlabs/rudder-server/commit/c74df1401ef1c49525f5d2d53dc31f2742c49ba1))
* lock by value ([#1842](https://github.com/rudderlabs/rudder-server/issues/1842)) ([777541c](https://github.com/rudderlabs/rudder-server/commit/777541cb6f8b9e1d164bfc0108f84192143e3621))
* **Makefile:** Keep separate cover profiles ([823ab85](https://github.com/rudderlabs/rudder-server/commit/823ab85666543d1fdcf9672f79a4f5327b2710bc))
* move initialisation to setup ([23445a4](https://github.com/rudderlabs/rudder-server/commit/23445a41c6a3bfd9deb1dbad365432dae0ee3f93))
* **multi-tenant:** etcd Key case fix ([#1954](https://github.com/rudderlabs/rudder-server/issues/1954)) ([304a0b7](https://github.com/rudderlabs/rudder-server/commit/304a0b7b73ff1eea3cc72738fb8c69d09ce0e73a))
* **multi-tenant:** multitenanat backend config ([#1930](https://github.com/rudderlabs/rudder-server/issues/1930)) ([1ed73fa](https://github.com/rudderlabs/rudder-server/commit/1ed73fac4ea400c8d987a07c39868033268fe577))
* ovverride arm64 check ([#1936](https://github.com/rudderlabs/rudder-server/issues/1936)) ([e887e23](https://github.com/rudderlabs/rudder-server/commit/e887e235479f94abb30c8d710d0c6ed7abd4c4b3))
* **rateLimit:** Moving Rate Limit Block post Validations ([4720e6b](https://github.com/rudderlabs/rudder-server/commit/4720e6b185ea21efc1388bace878bc9c388d35f5))
* **readme:** update developer machine setup link ([#1843](https://github.com/rudderlabs/rudder-server/issues/1843)) ([cd32fb7](https://github.com/rudderlabs/rudder-server/commit/cd32fb7b05b59c92ceea47f810debf0a8df1f32c))
* remove ginkgo version ([87c3d89](https://github.com/rudderlabs/rudder-server/commit/87c3d89a46a2ecb7ac4664989532caf833ac681e))
* Remove unused Setup and Finish methods ([0149a18](https://github.com/rudderlabs/rudder-server/commit/0149a184c41e1b0a80ab84031476d20986dfe6b1))
* reporting the drained events to the reports table ([#1982](https://github.com/rudderlabs/rudder-server/issues/1982)) ([b40dabe](https://github.com/rudderlabs/rudder-server/commit/b40dabee51ab96062f0cccbf089293b814753bde))
* **reporting:** gateway events are not reported when source is connected to no destination(or device mode destination) ([#1822](https://github.com/rudderlabs/rudder-server/issues/1822)) ([2962bd6](https://github.com/rudderlabs/rudder-server/commit/2962bd690381c151ed8d0fbcee2990a6cd1063d5))
* **router:** Added/Modified Stats for assistance in debugging for transformerProxy ([#1979](https://github.com/rudderlabs/rudder-server/issues/1979)) ([b79d9d9](https://github.com/rudderlabs/rudder-server/commit/b79d9d94ad37530cc9e0697babd4b8d79c214a02))
* **router:** panic sources grouped together ([#1846](https://github.com/rudderlabs/rudder-server/issues/1846)) ([69344c6](https://github.com/rudderlabs/rudder-server/commit/69344c691fccbd77398d88db3db1bcd2c72c6022))
* safe concurrent access of metric registry's index values ([#1805](https://github.com/rudderlabs/rudder-server/issues/1805)) ([7e672e6](https://github.com/rudderlabs/rudder-server/commit/7e672e6caa4121bbb85fd9e487a734a07fe23e20))
* Save responses from the destinations with odd content-type header ([#1749](https://github.com/rudderlabs/rudder-server/issues/1749)) ([67c1f59](https://github.com/rudderlabs/rudder-server/commit/67c1f59f45dd1e84fe2756e2aa2de1c957be1dc3))
* support multiple configvars registration ([#1878](https://github.com/rudderlabs/rudder-server/issues/1878)) ([e1ece33](https://github.com/rudderlabs/rudder-server/commit/e1ece3385da9744e902cd98056002d2d1f16d116))
* take care of nullable columns when retrieving dangling connections ([#1801](https://github.com/rudderlabs/rudder-server/issues/1801)) ([099b3c0](https://github.com/rudderlabs/rudder-server/commit/099b3c0e1a0d10086f6e8f906532219d22f0f155))
* **tests.yaml:** remove go get ginkgo ([5ad45bc](https://github.com/rudderlabs/rudder-server/commit/5ad45bc44ffa2511a484071669903c0fb0feabd4))
* **tests.yaml:** remove go get ginkgo open source ([bac703c](https://github.com/rudderlabs/rudder-server/commit/bac703ce20b5a6190b1531bddb670bf39422a869))
* **tooling:** add prometheus endpoints for OSS users ([867c9c3](https://github.com/rudderlabs/rudder-server/commit/867c9c3c4515d1713f3e50cb6039a40306542e7a))
* update enterprise commit ([ad3dc56](https://github.com/rudderlabs/rudder-server/commit/ad3dc56afc0e31b3048224697deba28ef5c3743e))
* Update enterprise commit ([55a0f83](https://github.com/rudderlabs/rudder-server/commit/55a0f8396d84c05c1382a8b13ae15e6f803f7342))
* use the correct measurement name and tags for aggregated pending events metrics ([#1891](https://github.com/rudderlabs/rudder-server/issues/1891)) ([5f45c1f](https://github.com/rudderlabs/rudder-server/commit/5f45c1f402093b6237485b026e8b64abec3caa5b))
* **warehouse:** Add explicit migration for pg notifier priority column ([#1898](https://github.com/rudderlabs/rudder-server/issues/1898)) ([224038d](https://github.com/rudderlabs/rudder-server/commit/224038d928d3df7baa39caa4c6fa0c4d0e41a8b8))
* **warehouse:** add support for multiline in deltalake. ([#1872](https://github.com/rudderlabs/rudder-server/issues/1872)) ([ecace44](https://github.com/rudderlabs/rudder-server/commit/ecace44de08c979cd27fc2d2bbe1abf361a3751e))
* **warehouse:** added ability to test destination credentials once the upload gets aborted ([#1890](https://github.com/rudderlabs/rudder-server/issues/1890)) ([fbc862d](https://github.com/rudderlabs/rudder-server/commit/fbc862d454d8a4759865b3e2bfc006e9ac1dea1e))
* **warehouse:** closing file while creating load file for warehouse configuration test ([#1919](https://github.com/rudderlabs/rudder-server/issues/1919)) ([8d71648](https://github.com/rudderlabs/rudder-server/commit/8d716483ade7e2c155b2dc791ccb1c365ec332fd))
* **warehouse:** columns need to be provided during copy command for deltalake ([#2033](https://github.com/rudderlabs/rudder-server/issues/2033)) ([75d15c6](https://github.com/rudderlabs/rudder-server/commit/75d15c638b929e93d43b32fa3e7e44ece4eb57de))
* **warehouse:** deltalake users table getting populated corruptly. ([#1976](https://github.com/rudderlabs/rudder-server/issues/1976)) ([#1977](https://github.com/rudderlabs/rudder-server/issues/1977)) ([8ba4182](https://github.com/rudderlabs/rudder-server/commit/8ba4182196565f134277fa7f43c6690bb0e7af1e))
* **warehouse:** dsiable reporting setup for slave ([#2037](https://github.com/rudderlabs/rudder-server/issues/2037)) ([983338a](https://github.com/rudderlabs/rudder-server/commit/983338ad9f62deb4213e783462e77a1c4114c3a8))
* **warehouse:** fix s3 manager for aws glue region ([#1951](https://github.com/rudderlabs/rudder-server/issues/1951)) ([539c0c9](https://github.com/rudderlabs/rudder-server/commit/539c0c9e7c6a3a9b74dec70a842a433ef6f02994))
* **warehouse:** fixing timeout issue for snowflake ([#1945](https://github.com/rudderlabs/rudder-server/issues/1945)) ([c82428a](https://github.com/rudderlabs/rudder-server/commit/c82428a85b2f256d40bbd9f6dc4198b82e67809d))
* **warehouse:** skip backendConfig check for slave ([#2034](https://github.com/rudderlabs/rudder-server/issues/2034)) ([e513501](https://github.com/rudderlabs/rudder-server/commit/e513501f931b4013456e95ab16bebc2b6118e6ca))
* **warehouse:** skipping bigquery integration test for now ([4bae57b](https://github.com/rudderlabs/rudder-server/commit/4bae57b5671a00e50a5c47454e1999d8183fadda))
* **warehouse:** updated reserved keywords for warehouse mssql and azure destination ([#1932](https://github.com/rudderlabs/rudder-server/issues/1932)) ([928d3d4](https://github.com/rudderlabs/rudder-server/commit/928d3d4193b5ddbe563c05f60371ef5879b2506e))
* **warehouse:** use correct locks for dateformat in processor ([#2020](https://github.com/rudderlabs/rudder-server/issues/2020)) ([972577a](https://github.com/rudderlabs/rudder-server/commit/972577a8c474cb8bdfbf228f9e3df621aa13ac99))
* **warehouse:** warehouse schema int to float schema fix ([#1974](https://github.com/rudderlabs/rudder-server/issues/1974)) ([bf46c85](https://github.com/rudderlabs/rudder-server/commit/bf46c850a5469acbb680f486f20d686b82fd2e6f))
* wrong routing of warehouse crash alerts ([#1926](https://github.com/rudderlabs/rudder-server/issues/1926)) ([e77dc83](https://github.com/rudderlabs/rudder-server/commit/e77dc830d222601832a4e3fca3afc56e2365f2b8))


### Miscellaneous Chores

* new release 0.1.10 ([e8fc750](https://github.com/rudderlabs/rudder-server/commit/e8fc750eff79aa558e26a2e5800f9841f4cbb268))
