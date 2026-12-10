# Changelog

## [0.6.0](https://github.com/FruitieX/tuya-mqtt/compare/v0.5.1...v0.6.0) (2026-12-10)


### Features

* improve connection handling ([f0bca72](https://github.com/FruitieX/tuya-mqtt/commit/f0bca72ff7f29c7602dfce6afd5efb775a5333d1))
* improve device event logging, prioritize commands ([4fc06a2](https://github.com/FruitieX/tuya-mqtt/commit/4fc06a22722b38470d5cc6b01165d26f5bc9dc04))
* inline tuya api library and add device reliability improvements ([32e01a1](https://github.com/FruitieX/tuya-mqtt/commit/32e01a19398f0f0180152d1fa47cf73b723f4c38))
* optional MQTT broker username and password ([e79a26c](https://github.com/FruitieX/tuya-mqtt/commit/e79a26c40d2029deca20a8871f0aaa36214c168c))
* random jitter in poll interval ([fde7bc2](https://github.com/FruitieX/tuya-mqtt/commit/fde7bc2887bd7b8b82b609d56e54495520f5cae2))


### Bug Fixes

* **deps:** drop unused rumqttc TLS stack and refresh lockfiles ([80fef61](https://github.com/FruitieX/tuya-mqtt/commit/80fef61d890cb4ab9dad21093a91256a832e4a37))
* **deps:** pin dependencies ([#477](https://github.com/FruitieX/tuya-mqtt/issues/477)) ([1fffd44](https://github.com/FruitieX/tuya-mqtt/commit/1fffd44d6f71293370ad4e6566378e7daadd1478))
* **deps:** update rust crate aes to v0.9.4 ([#539](https://github.com/FruitieX/tuya-mqtt/issues/539)) ([80f7451](https://github.com/FruitieX/tuya-mqtt/commit/80f7451b016840ad2cfefab28debf609e4f65ccc))
* **deps:** update rust crate anyhow to v1.0.100 ([#447](https://github.com/FruitieX/tuya-mqtt/issues/447)) ([57f062c](https://github.com/FruitieX/tuya-mqtt/commit/57f062c28e2ed42e03527825476c6f278a43a08f))
* **deps:** update rust crate anyhow to v1.0.104 ([#490](https://github.com/FruitieX/tuya-mqtt/issues/490)) ([900d58b](https://github.com/FruitieX/tuya-mqtt/commit/900d58bbab88e0e96f1c017800905badf85b5523))
* **deps:** update rust crate anyhow to v1.0.105 ([#549](https://github.com/FruitieX/tuya-mqtt/issues/549)) ([8159ce2](https://github.com/FruitieX/tuya-mqtt/commit/8159ce26c2e0175261a96c5bd19fccfa050aed20))
* **deps:** update rust crate anyhow to v1.0.96 ([#353](https://github.com/FruitieX/tuya-mqtt/issues/353)) ([22d315a](https://github.com/FruitieX/tuya-mqtt/commit/22d315a91a3dab5f2611a76a8b7c0ddd6a1f0be1))
* **deps:** update rust crate anyhow to v1.0.97 ([#363](https://github.com/FruitieX/tuya-mqtt/issues/363)) ([4477a6d](https://github.com/FruitieX/tuya-mqtt/commit/4477a6d8a83d980c710be2b2de9c2cb9bfe29ea4))
* **deps:** update rust crate anyhow to v1.0.98 ([#385](https://github.com/FruitieX/tuya-mqtt/issues/385)) ([fc7828f](https://github.com/FruitieX/tuya-mqtt/commit/fc7828f96228a53a215cf3f6ebf277c4b0d2ad87))
* **deps:** update rust crate anyhow to v1.0.99 ([#428](https://github.com/FruitieX/tuya-mqtt/issues/428)) ([0b05987](https://github.com/FruitieX/tuya-mqtt/commit/0b05987d334a7b2d21125feaf7f9ff5447da4b0e))
* **deps:** update rust crate base64 to 0.23 ([#478](https://github.com/FruitieX/tuya-mqtt/issues/478)) ([7ddf506](https://github.com/FruitieX/tuya-mqtt/commit/7ddf506f5c49c2c1c6eeaac743da5665df2b1ad0))
* **deps:** update rust crate chrono to v0.4.45 ([#491](https://github.com/FruitieX/tuya-mqtt/issues/491)) ([63cd121](https://github.com/FruitieX/tuya-mqtt/commit/63cd121bf3d3903c4fd3073b0d9683c4e1205eb1))
* **deps:** update rust crate config to v0.15.11 ([#370](https://github.com/FruitieX/tuya-mqtt/issues/370)) ([b7f8a34](https://github.com/FruitieX/tuya-mqtt/commit/b7f8a34e6e49706db05e34820df8fae69b5a717b))
* **deps:** update rust crate config to v0.15.12 ([#412](https://github.com/FruitieX/tuya-mqtt/issues/412)) ([dfd1d6a](https://github.com/FruitieX/tuya-mqtt/commit/dfd1d6a682e5169e67ca77b5fa7e0d910ddce2ac))
* **deps:** update rust crate config to v0.15.13 ([#413](https://github.com/FruitieX/tuya-mqtt/issues/413)) ([e91dfe9](https://github.com/FruitieX/tuya-mqtt/commit/e91dfe9c954edd09d923366c9ca98e16a7b087be))
* **deps:** update rust crate config to v0.15.14 ([#429](https://github.com/FruitieX/tuya-mqtt/issues/429)) ([28787d8](https://github.com/FruitieX/tuya-mqtt/commit/28787d8062f774f968ce294003317f56c52fc02f))
* **deps:** update rust crate config to v0.15.15 ([#434](https://github.com/FruitieX/tuya-mqtt/issues/434)) ([bf6a0f7](https://github.com/FruitieX/tuya-mqtt/commit/bf6a0f79d117ea38c0652706ee93e466dc21bf14))
* **deps:** update rust crate config to v0.15.16 ([#444](https://github.com/FruitieX/tuya-mqtt/issues/444)) ([6742b50](https://github.com/FruitieX/tuya-mqtt/commit/6742b50acb17484ea611ec50da78789c274aa892))
* **deps:** update rust crate config to v0.15.17 ([#450](https://github.com/FruitieX/tuya-mqtt/issues/450)) ([d2a5ad2](https://github.com/FruitieX/tuya-mqtt/commit/d2a5ad2ca9288e2bd664071895cd7a4577f16a25))
* **deps:** update rust crate config to v0.15.18 ([#453](https://github.com/FruitieX/tuya-mqtt/issues/453)) ([13de6a9](https://github.com/FruitieX/tuya-mqtt/commit/13de6a9da5341f85a7b983f749b283934592286b))
* **deps:** update rust crate config to v0.15.19 ([#463](https://github.com/FruitieX/tuya-mqtt/issues/463)) ([00bac34](https://github.com/FruitieX/tuya-mqtt/commit/00bac347087a0137e714846400b24b3336a9bf4d))
* **deps:** update rust crate config to v0.15.25 ([#492](https://github.com/FruitieX/tuya-mqtt/issues/492)) ([ba4d4a8](https://github.com/FruitieX/tuya-mqtt/commit/ba4d4a857cc63a93e1eefb9e3d200d9cee78dede))
* **deps:** update rust crate config to v0.15.26 ([#515](https://github.com/FruitieX/tuya-mqtt/issues/515)) ([9367ff1](https://github.com/FruitieX/tuya-mqtt/commit/9367ff1662a5b959154c5131230ce8b8f236385b))
* **deps:** update rust crate config to v0.15.27 ([#518](https://github.com/FruitieX/tuya-mqtt/issues/518)) ([7cccfed](https://github.com/FruitieX/tuya-mqtt/commit/7cccfed8f147c41ac2e2407526eb607104350e35))
* **deps:** update rust crate config to v0.15.5 ([#334](https://github.com/FruitieX/tuya-mqtt/issues/334)) ([e9e556b](https://github.com/FruitieX/tuya-mqtt/commit/e9e556b294efc0cb3e495f9804cb77a4bc26988a))
* **deps:** update rust crate config to v0.15.6 ([#337](https://github.com/FruitieX/tuya-mqtt/issues/337)) ([9603fd6](https://github.com/FruitieX/tuya-mqtt/commit/9603fd65d56a12daeaf99a2345d12911f6c8043b))
* **deps:** update rust crate config to v0.15.7 ([#346](https://github.com/FruitieX/tuya-mqtt/issues/346)) ([d4b6eb4](https://github.com/FruitieX/tuya-mqtt/commit/d4b6eb48f153e3bb31d5a791095933bd5a0dbb61))
* **deps:** update rust crate config to v0.15.8 ([#350](https://github.com/FruitieX/tuya-mqtt/issues/350)) ([c713ad5](https://github.com/FruitieX/tuya-mqtt/commit/c713ad5763bf687b64f018b8ca8ac93c0fd41efc))
* **deps:** update rust crate config to v0.15.9 ([#365](https://github.com/FruitieX/tuya-mqtt/issues/365)) ([45c1410](https://github.com/FruitieX/tuya-mqtt/commit/45c14104d31f25f376f1f4da4a84f6e9b9bd9028))
* **deps:** update rust crate env_logger to v0.11.11 ([#493](https://github.com/FruitieX/tuya-mqtt/issues/493)) ([26f6735](https://github.com/FruitieX/tuya-mqtt/commit/26f673563253895c17a797661a394ebf3f0f83f0))
* **deps:** update rust crate env_logger to v0.11.12 ([#546](https://github.com/FruitieX/tuya-mqtt/issues/546)) ([71f4836](https://github.com/FruitieX/tuya-mqtt/commit/71f483691eb35aecd99f56e6725e0fd5d0197f61))
* **deps:** update rust crate env_logger to v0.11.13 ([#557](https://github.com/FruitieX/tuya-mqtt/issues/557)) ([5a66122](https://github.com/FruitieX/tuya-mqtt/commit/5a66122cd2a09bc16a406baadcc14481703ccfc1))
* **deps:** update rust crate env_logger to v0.11.7 ([#369](https://github.com/FruitieX/tuya-mqtt/issues/369)) ([caacdfe](https://github.com/FruitieX/tuya-mqtt/commit/caacdfe7e8aaf23afcb94cfdfb1c41883084aa7b))
* **deps:** update rust crate env_logger to v0.11.8 ([#381](https://github.com/FruitieX/tuya-mqtt/issues/381)) ([a385d75](https://github.com/FruitieX/tuya-mqtt/commit/a385d756c46493d72afdcd90f51b347aa7b62f29))
* **deps:** update rust crate futures to v0.3.34 ([#494](https://github.com/FruitieX/tuya-mqtt/issues/494)) ([9278480](https://github.com/FruitieX/tuya-mqtt/commit/92784802ff3d39fa727ab1dfb6b38cb395a4df32))
* **deps:** update rust crate log to v0.4.24 ([#333](https://github.com/FruitieX/tuya-mqtt/issues/333)) ([5149a26](https://github.com/FruitieX/tuya-mqtt/commit/5149a26fdc8ebdcc0f0a1456d663b30d35ac109a))
* **deps:** update rust crate log to v0.4.25 ([#336](https://github.com/FruitieX/tuya-mqtt/issues/336)) ([3c56590](https://github.com/FruitieX/tuya-mqtt/commit/3c5659057d2f689df5a622d8826e82306e74ba6d))
* **deps:** update rust crate log to v0.4.26 ([#357](https://github.com/FruitieX/tuya-mqtt/issues/357)) ([6d81bb1](https://github.com/FruitieX/tuya-mqtt/commit/6d81bb1e9efb0a367cec974bab4bc5414a5ff38d))
* **deps:** update rust crate log to v0.4.27 ([#378](https://github.com/FruitieX/tuya-mqtt/issues/378)) ([8478742](https://github.com/FruitieX/tuya-mqtt/commit/84787426ee73b5f65f21d3f08bace5e487c08a35))
* **deps:** update rust crate log to v0.4.28 ([#435](https://github.com/FruitieX/tuya-mqtt/issues/435)) ([9aefcd9](https://github.com/FruitieX/tuya-mqtt/commit/9aefcd9e3d395331afa3b762834ab05396a27144))
* **deps:** update rust crate log to v0.4.29 ([#474](https://github.com/FruitieX/tuya-mqtt/issues/474)) ([8cac9b3](https://github.com/FruitieX/tuya-mqtt/commit/8cac9b368bab8227666152ae6921c9a6d2269947))
* **deps:** update rust crate log to v0.4.34 ([#495](https://github.com/FruitieX/tuya-mqtt/issues/495)) ([6385bfe](https://github.com/FruitieX/tuya-mqtt/commit/6385bfe5b7ff9a1359706da5c51c2832d463dffc))
* **deps:** update rust crate log to v0.4.35 ([#536](https://github.com/FruitieX/tuya-mqtt/issues/536)) ([8eb8fbb](https://github.com/FruitieX/tuya-mqtt/commit/8eb8fbbf26873e64fb2d74630b40a5f59b308858))
* **deps:** update rust crate md5 to 0.8 ([#480](https://github.com/FruitieX/tuya-mqtt/issues/480)) ([8524053](https://github.com/FruitieX/tuya-mqtt/commit/8524053342987ae45a1f2cbe6910332a9a9340bf))
* **deps:** update rust crate num-derive to v0.5.1 ([#504](https://github.com/FruitieX/tuya-mqtt/issues/504)) ([8d18044](https://github.com/FruitieX/tuya-mqtt/commit/8d18044b75abb6b8e2dd06fb1baae9098b3a8f30))
* **deps:** update rust crate once_cell to v1.21.4 ([#496](https://github.com/FruitieX/tuya-mqtt/issues/496)) ([dfb59a3](https://github.com/FruitieX/tuya-mqtt/commit/dfb59a3841008b61df2a863e8f628a9b45fef010))
* **deps:** update rust crate palette to v0.7.7 ([#497](https://github.com/FruitieX/tuya-mqtt/issues/497)) ([3e6a17b](https://github.com/FruitieX/tuya-mqtt/commit/3e6a17b6c365eb657f3bac9ab8bc9a7c2ef06774))
* **deps:** update rust crate rand to v0.10.4 ([#544](https://github.com/FruitieX/tuya-mqtt/issues/544)) ([096a81c](https://github.com/FruitieX/tuya-mqtt/commit/096a81c8be30aa147209a69101996ad65a692150))
* **deps:** update rust crate rand to v0.10.5 ([#558](https://github.com/FruitieX/tuya-mqtt/issues/558)) ([699d992](https://github.com/FruitieX/tuya-mqtt/commit/699d99276b7846d6b86ffdb7f81266d3d7440177))
* **deps:** update rust crate rumqttc to v0.25.0 ([#438](https://github.com/FruitieX/tuya-mqtt/issues/438)) ([322bf47](https://github.com/FruitieX/tuya-mqtt/commit/322bf47cdcdd098a389d681f35993b4cb5f4f301))
* **deps:** update rust crate rumqttc to v0.25.1 ([#467](https://github.com/FruitieX/tuya-mqtt/issues/467)) ([2096f4e](https://github.com/FruitieX/tuya-mqtt/commit/2096f4ebc99a6dbed5e8490d99e10bc2bfc8db29))
* **deps:** update rust crate rust-async-tuyapi to v1.1.1 ([#471](https://github.com/FruitieX/tuya-mqtt/issues/471)) ([e16ee68](https://github.com/FruitieX/tuya-mqtt/commit/e16ee681825700b63511f469f32edcb7bca23295))
* **deps:** update rust crate serde to v1.0.218 ([#354](https://github.com/FruitieX/tuya-mqtt/issues/354)) ([d3b4d83](https://github.com/FruitieX/tuya-mqtt/commit/d3b4d83edd74ffac94f90bfbc8bbb683b1670331))
* **deps:** update rust crate serde to v1.0.219 ([#367](https://github.com/FruitieX/tuya-mqtt/issues/367)) ([36e9ba2](https://github.com/FruitieX/tuya-mqtt/commit/36e9ba2126344eafcc54589b360bbb452b63f8e7))
* **deps:** update rust crate serde to v1.0.221 ([#439](https://github.com/FruitieX/tuya-mqtt/issues/439)) ([0b61602](https://github.com/FruitieX/tuya-mqtt/commit/0b6160206747b9e6d40d56b2eb45806dd5741deb))
* **deps:** update rust crate serde to v1.0.223 ([#442](https://github.com/FruitieX/tuya-mqtt/issues/442)) ([0bb3bb7](https://github.com/FruitieX/tuya-mqtt/commit/0bb3bb7add76bc9c4ca927e8699266e72870edd8))
* **deps:** update rust crate serde to v1.0.225 ([#445](https://github.com/FruitieX/tuya-mqtt/issues/445)) ([259e4db](https://github.com/FruitieX/tuya-mqtt/commit/259e4db4451ede6992906921984f61d5408a4fb7))
* **deps:** update rust crate serde to v1.0.226 ([#448](https://github.com/FruitieX/tuya-mqtt/issues/448)) ([5a29bb4](https://github.com/FruitieX/tuya-mqtt/commit/5a29bb41d2ba4ca36b2c3f5e430f67f36626b106))
* **deps:** update rust crate serde to v1.0.228 ([#451](https://github.com/FruitieX/tuya-mqtt/issues/451)) ([0374fd6](https://github.com/FruitieX/tuya-mqtt/commit/0374fd61bd7d1e808eba1d2091a55955efb87acb))
* **deps:** update rust crate serde to v1.0.229 ([#498](https://github.com/FruitieX/tuya-mqtt/issues/498)) ([f4cb8ff](https://github.com/FruitieX/tuya-mqtt/commit/f4cb8ffcee12d2b28c25f034eda5cb11a8471b64))
* **deps:** update rust crate serde to v1.0.230 ([#556](https://github.com/FruitieX/tuya-mqtt/issues/556)) ([26c6d4b](https://github.com/FruitieX/tuya-mqtt/commit/26c6d4b842e75b2384193642fcebd55b2b228b8a))
* **deps:** update rust crate serde_json to v1.0.136 ([#339](https://github.com/FruitieX/tuya-mqtt/issues/339)) ([d98d3e1](https://github.com/FruitieX/tuya-mqtt/commit/d98d3e1a173a6b17c8617e1bceb862ac41c35c59))
* **deps:** update rust crate serde_json to v1.0.137 ([#340](https://github.com/FruitieX/tuya-mqtt/issues/340)) ([e31fed2](https://github.com/FruitieX/tuya-mqtt/commit/e31fed2d877e95f4455b54d717a9224b097eefe4))
* **deps:** update rust crate serde_json to v1.0.138 ([#344](https://github.com/FruitieX/tuya-mqtt/issues/344)) ([71f82de](https://github.com/FruitieX/tuya-mqtt/commit/71f82de0ca180dcc878bf3e796b39c94bc06450f))
* **deps:** update rust crate serde_json to v1.0.139 ([#355](https://github.com/FruitieX/tuya-mqtt/issues/355)) ([fba4411](https://github.com/FruitieX/tuya-mqtt/commit/fba44115bd7f2296e8a09d115c6d1c0b3ee79862))
* **deps:** update rust crate serde_json to v1.0.140 ([#364](https://github.com/FruitieX/tuya-mqtt/issues/364)) ([1a70a60](https://github.com/FruitieX/tuya-mqtt/commit/1a70a60eb4d8f93e3945460fa73609d0736cd116))
* **deps:** update rust crate serde_json to v1.0.141 ([#415](https://github.com/FruitieX/tuya-mqtt/issues/415)) ([8d79d14](https://github.com/FruitieX/tuya-mqtt/commit/8d79d144bcb68c9916db0e5896973cf8c793b1f2))
* **deps:** update rust crate serde_json to v1.0.142 ([#419](https://github.com/FruitieX/tuya-mqtt/issues/419)) ([89bdd24](https://github.com/FruitieX/tuya-mqtt/commit/89bdd243829f05a87ba1a7c57ca67060db6ffca3))
* **deps:** update rust crate serde_json to v1.0.143 ([#431](https://github.com/FruitieX/tuya-mqtt/issues/431)) ([3a4442f](https://github.com/FruitieX/tuya-mqtt/commit/3a4442fe64e5f5c7ca8eb76a2e743dd71174882a))
* **deps:** update rust crate serde_json to v1.0.144 ([#440](https://github.com/FruitieX/tuya-mqtt/issues/440)) ([86f8899](https://github.com/FruitieX/tuya-mqtt/commit/86f8899be10cdb48e1c5eaf90d42f8cfb31ddd1d))
* **deps:** update rust crate serde_json to v1.0.145 ([#441](https://github.com/FruitieX/tuya-mqtt/issues/441)) ([8cbb102](https://github.com/FruitieX/tuya-mqtt/commit/8cbb1027dc808a41d77b377ff41e42ed42d73cbd))
* **deps:** update rust crate serde_json to v1.0.151 ([#486](https://github.com/FruitieX/tuya-mqtt/issues/486)) ([9c40697](https://github.com/FruitieX/tuya-mqtt/commit/9c40697cd17553ebbd0451758df427316bb5c0f3))
* **deps:** update rust crate serde_json to v1.0.152 ([#522](https://github.com/FruitieX/tuya-mqtt/issues/522)) ([c45eea0](https://github.com/FruitieX/tuya-mqtt/commit/c45eea0a05b549e75a065a13f266f4b101c29543))
* **deps:** update rust crate serde_json to v1.0.154 ([#523](https://github.com/FruitieX/tuya-mqtt/issues/523)) ([cde0b3a](https://github.com/FruitieX/tuya-mqtt/commit/cde0b3a5a35f5da729bcc033367beb8cb89d065d))
* **deps:** update rust crate serde_json to v1.0.157 ([#553](https://github.com/FruitieX/tuya-mqtt/issues/553)) ([d7fe64a](https://github.com/FruitieX/tuya-mqtt/commit/d7fe64af104641f4b6466cfaf993866b0c08d5e3))
* **deps:** update rust crate sha2 to v0.11.2 ([#550](https://github.com/FruitieX/tuya-mqtt/issues/550)) ([4129f9d](https://github.com/FruitieX/tuya-mqtt/commit/4129f9db6d6d41adb5bad5ef9b137985fc82e188))
* **deps:** update rust crate sha2 to v0.11.3 ([#552](https://github.com/FruitieX/tuya-mqtt/issues/552)) ([6719cc4](https://github.com/FruitieX/tuya-mqtt/commit/6719cc41e17c3adff49b2409fe37991fddf1cba7))
* **deps:** update rust crate thiserror to v2 ([#482](https://github.com/FruitieX/tuya-mqtt/issues/482)) ([114fc5b](https://github.com/FruitieX/tuya-mqtt/commit/114fc5bc1e6327a8ec0cdc11ca84bf3c9caec066))
* **deps:** update rust crate thiserror to v2.0.20 ([#499](https://github.com/FruitieX/tuya-mqtt/issues/499)) ([6641f46](https://github.com/FruitieX/tuya-mqtt/commit/6641f4666780e326b6fd3e0181d2a0b95464e35b))
* **deps:** update rust crate thiserror to v2.0.21 ([#516](https://github.com/FruitieX/tuya-mqtt/issues/516)) ([5fa42dc](https://github.com/FruitieX/tuya-mqtt/commit/5fa42dca82030b85f3b287d749fe2fa246aa80ab))
* **deps:** update rust crate tokio to v1.43.0 ([#330](https://github.com/FruitieX/tuya-mqtt/issues/330)) ([d8cba42](https://github.com/FruitieX/tuya-mqtt/commit/d8cba426638c75b7e13cf4fb27a418631f4519bf))
* **deps:** update rust crate tokio to v1.44.0 ([#366](https://github.com/FruitieX/tuya-mqtt/issues/366)) ([f7bf969](https://github.com/FruitieX/tuya-mqtt/commit/f7bf969823ffc48355ba0c15499a3467c208e290))
* **deps:** update rust crate tokio to v1.44.1 ([#371](https://github.com/FruitieX/tuya-mqtt/issues/371)) ([7b635d9](https://github.com/FruitieX/tuya-mqtt/commit/7b635d9e157d5a160062b23af4da9f9b9de13927))
* **deps:** update rust crate tokio to v1.44.2 ([#383](https://github.com/FruitieX/tuya-mqtt/issues/383)) ([7f26505](https://github.com/FruitieX/tuya-mqtt/commit/7f26505bb410904d7528eeeb0c37523933f0614d))
* **deps:** update rust crate tokio to v1.45.0 ([#391](https://github.com/FruitieX/tuya-mqtt/issues/391)) ([d7ad7a4](https://github.com/FruitieX/tuya-mqtt/commit/d7ad7a4980a292fa8f22823af5c6fa3393dd1e2a))
* **deps:** update rust crate tokio to v1.45.1 ([#396](https://github.com/FruitieX/tuya-mqtt/issues/396)) ([1d9b188](https://github.com/FruitieX/tuya-mqtt/commit/1d9b188bd23813bb0921303424f9477610535966))
* **deps:** update rust crate tokio to v1.46.0 ([#409](https://github.com/FruitieX/tuya-mqtt/issues/409)) ([b0524c2](https://github.com/FruitieX/tuya-mqtt/commit/b0524c2de1507447e9c2c2730150d1830460cc9a))
* **deps:** update rust crate tokio to v1.46.1 ([#410](https://github.com/FruitieX/tuya-mqtt/issues/410)) ([e1e4ab7](https://github.com/FruitieX/tuya-mqtt/commit/e1e4ab771b30d195b14df84fde4a8ae25e5d9fec))
* **deps:** update rust crate tokio to v1.47.0 ([#417](https://github.com/FruitieX/tuya-mqtt/issues/417)) ([49d456f](https://github.com/FruitieX/tuya-mqtt/commit/49d456f3fd037208845bd58db22a624b7b05a6e7))
* **deps:** update rust crate tokio to v1.47.1 ([#421](https://github.com/FruitieX/tuya-mqtt/issues/421)) ([f2fce17](https://github.com/FruitieX/tuya-mqtt/commit/f2fce17802799667725bf05913a834e38eb35593))
* **deps:** update rust crate tokio to v1.48.0 ([#455](https://github.com/FruitieX/tuya-mqtt/issues/455)) ([edb89a7](https://github.com/FruitieX/tuya-mqtt/commit/edb89a7b60fcf17177e206ee87c5f4b8816d0727))
* **deps:** update rust crate tokio to v1.53.1 ([#507](https://github.com/FruitieX/tuya-mqtt/issues/507)) ([92fd0cc](https://github.com/FruitieX/tuya-mqtt/commit/92fd0cce5c61fa66f74359550c7079a67b892a35))
* **deps:** update rust crate tokio to v1.53.2 ([#520](https://github.com/FruitieX/tuya-mqtt/issues/520)) ([960fb83](https://github.com/FruitieX/tuya-mqtt/commit/960fb83af30a4abf5736654cded062d3c6a02b63))
* **deps:** update rust crate tokio to v1.53.3 ([#525](https://github.com/FruitieX/tuya-mqtt/issues/525)) ([474c87a](https://github.com/FruitieX/tuya-mqtt/commit/474c87a7f46baa1a404ee9597624ee14af73ccf3))
* **deps:** update rust crate tokio to v1.54.0 ([#530](https://github.com/FruitieX/tuya-mqtt/issues/530)) ([ed90f63](https://github.com/FruitieX/tuya-mqtt/commit/ed90f639b102aca6a609cd5c27a6b861b5968763))
* **deps:** update rust crate tokio to v1.54.1 ([#532](https://github.com/FruitieX/tuya-mqtt/issues/532)) ([a22b21e](https://github.com/FruitieX/tuya-mqtt/commit/a22b21e1527c6d807e8f3cf6e77f0edc3c561f0e))
* **deps:** update RustCrypto crates, nom to v8 and rand to v0.10.3 ([8a1ac12](https://github.com/FruitieX/tuya-mqtt/commit/8a1ac1231fb4cbf28a71f6674319816da686e18a))
* **mqtt:** don't await subscribe inside the event loop ([243cc75](https://github.com/FruitieX/tuya-mqtt/commit/243cc759bebbe739fd0200d31b1bcc9d6aa6f89a))
* reduce log spam ([8d8c7ec](https://github.com/FruitieX/tuya-mqtt/commit/8d8c7ecf03e46f6145194feec0990278e0b9e4f7))
* tweak timeouts ([6ca9501](https://github.com/FruitieX/tuya-mqtt/commit/6ca95011516b5eb4eebed33527677f80f5256881))

## [0.5.1](https://github.com/FruitieX/tuya-mqtt/compare/v0.5.0...v0.5.1) (2025-01-08)


### Bug Fixes

* **deps:** update rust crate anyhow to v1.0.80 ([78fcf1d](https://github.com/FruitieX/tuya-mqtt/commit/78fcf1d4c872f2b780ec48341bcf7158524e71b0))
* **deps:** update rust crate anyhow to v1.0.81 ([88b1b60](https://github.com/FruitieX/tuya-mqtt/commit/88b1b60f3838e34c0552c1cd7f270437304dff89))
* **deps:** update rust crate anyhow to v1.0.82 ([4c1f408](https://github.com/FruitieX/tuya-mqtt/commit/4c1f408760a101df08a12840a05588a41ba998df))
* **deps:** update rust crate anyhow to v1.0.83 ([6881f8b](https://github.com/FruitieX/tuya-mqtt/commit/6881f8bd87e2e9be0fab5c6cb3bb774eda84b4a9))
* **deps:** update rust crate anyhow to v1.0.85 ([0cc2035](https://github.com/FruitieX/tuya-mqtt/commit/0cc2035390c82f708a31c7aa65cb168834c83f00))
* **deps:** update rust crate anyhow to v1.0.86 ([a00c767](https://github.com/FruitieX/tuya-mqtt/commit/a00c7675b57fb321851628cbb5758f8a63179747))
* **deps:** update rust crate anyhow to v1.0.87 ([db3169f](https://github.com/FruitieX/tuya-mqtt/commit/db3169fe08a74de8da1ed1b1388749d9a00e1ca9))
* **deps:** update rust crate anyhow to v1.0.88 ([04c8497](https://github.com/FruitieX/tuya-mqtt/commit/04c8497ec5497e41a9f5424aa99ab08d0489165d))
* **deps:** update rust crate anyhow to v1.0.89 ([016f2e1](https://github.com/FruitieX/tuya-mqtt/commit/016f2e137b293de610ef613c639bc2c0be61083d))
* **deps:** update rust crate anyhow to v1.0.90 ([683697a](https://github.com/FruitieX/tuya-mqtt/commit/683697ae9cca4e2debd1a5c68ce890ef3748e8c9))
* **deps:** update rust crate anyhow to v1.0.91 ([5f30957](https://github.com/FruitieX/tuya-mqtt/commit/5f3095733be9dda5d4eb41d6967d0313045be2fc))
* **deps:** update rust crate anyhow to v1.0.92 ([0bba03a](https://github.com/FruitieX/tuya-mqtt/commit/0bba03a6e11618453f1df1f7135a301265929582))
* **deps:** update rust crate anyhow to v1.0.93 ([f1ba811](https://github.com/FruitieX/tuya-mqtt/commit/f1ba81147e8fdaf2ab8213c7803ed7868f3addd8))
* **deps:** update rust crate anyhow to v1.0.94 ([#311](https://github.com/FruitieX/tuya-mqtt/issues/311)) ([065f6a4](https://github.com/FruitieX/tuya-mqtt/commit/065f6a4f7928cc48c188028156510022264a45b7))
* **deps:** update rust crate anyhow to v1.0.95 ([#321](https://github.com/FruitieX/tuya-mqtt/issues/321)) ([bd516ba](https://github.com/FruitieX/tuya-mqtt/commit/bd516baa2493021814d8c9fc80cdd1d07984ac16))
* **deps:** update rust crate config to v0.14.0 ([75b55a0](https://github.com/FruitieX/tuya-mqtt/commit/75b55a03892e147236eea24add4964c331418152))
* **deps:** update rust crate config to v0.14.1 ([13cadd8](https://github.com/FruitieX/tuya-mqtt/commit/13cadd8ecb6ee605124dc7c13877fe80132d8a6c))
* **deps:** update rust crate config to v0.15.0 ([#316](https://github.com/FruitieX/tuya-mqtt/issues/316)) ([627f795](https://github.com/FruitieX/tuya-mqtt/commit/627f79549a63b11dac81caccb2f3c85bc3370134))
* **deps:** update rust crate config to v0.15.3 ([#317](https://github.com/FruitieX/tuya-mqtt/issues/317)) ([7592765](https://github.com/FruitieX/tuya-mqtt/commit/7592765f0793a460c51076e1c7a5bb6f4c03584d))
* **deps:** update rust crate config to v0.15.4 ([#318](https://github.com/FruitieX/tuya-mqtt/issues/318)) ([b9e0ded](https://github.com/FruitieX/tuya-mqtt/commit/b9e0ded561e10e86a1cdf0a5de6717e083819410))
* **deps:** update rust crate env_logger to v0.10.2 ([f350b30](https://github.com/FruitieX/tuya-mqtt/commit/f350b307a9b4b830feb1c91e5158eca458cf9726))
* **deps:** update rust crate env_logger to v0.11.0 ([c2cf01f](https://github.com/FruitieX/tuya-mqtt/commit/c2cf01f8b7a9fdab736cb8bf245bc3f5829e7fa8))
* **deps:** update rust crate env_logger to v0.11.1 ([e87e264](https://github.com/FruitieX/tuya-mqtt/commit/e87e264c6c63b353b791b907083eaa4effddb37a))
* **deps:** update rust crate env_logger to v0.11.2 ([740d493](https://github.com/FruitieX/tuya-mqtt/commit/740d4933eca6f9074a79c31fb27640c661acf53d))
* **deps:** update rust crate env_logger to v0.11.3 ([fbc1ead](https://github.com/FruitieX/tuya-mqtt/commit/fbc1eadf2808f2d9e2832a5f250dfc0caeffa98a))
* **deps:** update rust crate env_logger to v0.11.4 ([40a13f9](https://github.com/FruitieX/tuya-mqtt/commit/40a13f99ef9ce25a37b1e4d04f01b168da46916a))
* **deps:** update rust crate env_logger to v0.11.5 ([fb03abc](https://github.com/FruitieX/tuya-mqtt/commit/fb03abc5635d53be5906c4de39150847848570d4))
* **deps:** update rust crate env_logger to v0.11.6 ([#319](https://github.com/FruitieX/tuya-mqtt/issues/319)) ([c1acd58](https://github.com/FruitieX/tuya-mqtt/commit/c1acd5895f5e171486cdb574c98a0e6ab0f9948c))
* **deps:** update rust crate futures to v0.3.31 ([bfa709d](https://github.com/FruitieX/tuya-mqtt/commit/bfa709dab85fe7e01c16f3293c20bc9e063f467c))
* **deps:** update rust crate log to v0.4.21 ([c9bc321](https://github.com/FruitieX/tuya-mqtt/commit/c9bc32175b005bbf6a50e878f239fd9200c362b7))
* **deps:** update rust crate log to v0.4.22 ([b7cd244](https://github.com/FruitieX/tuya-mqtt/commit/b7cd2440a46a2d2ab6c6e57debfc356d26b0952e))
* **deps:** update rust crate palette to v0.7.4 ([a528354](https://github.com/FruitieX/tuya-mqtt/commit/a528354776cdd5c4e6398b405bac888fde45b8c0))
* **deps:** update rust crate palette to v0.7.5 ([7f18ef1](https://github.com/FruitieX/tuya-mqtt/commit/7f18ef12b977579937575f5ea6a7a268fdb7a7f8))
* **deps:** update rust crate palette to v0.7.6 ([4daf374](https://github.com/FruitieX/tuya-mqtt/commit/4daf3749bc89ac39ab17ec1b4f1f0e3af29bfaf3))
* **deps:** update rust crate rumqttc to v0.24.0 ([c774e7f](https://github.com/FruitieX/tuya-mqtt/commit/c774e7fc6a5c1a574cceb42b0ffb579055f720e3))
* **deps:** update rust crate serde to v1.0.195 ([df814c6](https://github.com/FruitieX/tuya-mqtt/commit/df814c6a8c151f51353f0ca85173fa5cdfd2a2aa))
* **deps:** update rust crate serde to v1.0.196 ([62ab4ef](https://github.com/FruitieX/tuya-mqtt/commit/62ab4efa80d6edcc07c98d72810b97674f4542a6))
* **deps:** update rust crate serde to v1.0.197 ([0a2df73](https://github.com/FruitieX/tuya-mqtt/commit/0a2df73387616897bd4bc8529a859abeea1a26cc))
* **deps:** update rust crate serde to v1.0.198 ([81d467c](https://github.com/FruitieX/tuya-mqtt/commit/81d467c52b37d060fd415f0f68293bed8882bdf4))
* **deps:** update rust crate serde to v1.0.199 ([c299963](https://github.com/FruitieX/tuya-mqtt/commit/c299963770aa614147d1eca773d5e206cd50bfaf))
* **deps:** update rust crate serde to v1.0.200 ([da0a840](https://github.com/FruitieX/tuya-mqtt/commit/da0a8408577f5922fbea3127c3bf36b9a91999d7))
* **deps:** update rust crate serde to v1.0.201 ([3e8bd64](https://github.com/FruitieX/tuya-mqtt/commit/3e8bd64ffe0340e51141dc7fa6b38a19fa3e1834))
* **deps:** update rust crate serde to v1.0.202 ([ffde3ff](https://github.com/FruitieX/tuya-mqtt/commit/ffde3ff7552a88e80ed16655a43c6f54ce0d86a5))
* **deps:** update rust crate serde to v1.0.203 ([a874e84](https://github.com/FruitieX/tuya-mqtt/commit/a874e8494bef7c1d72e37810c1e0ee8a841560d1))
* **deps:** update rust crate serde to v1.0.204 ([b74c39f](https://github.com/FruitieX/tuya-mqtt/commit/b74c39f360d65c9962c38a59249fdab3efee9719))
* **deps:** update rust crate serde to v1.0.205 ([679f0fc](https://github.com/FruitieX/tuya-mqtt/commit/679f0fcd1b4371cc1ae3ea283c85ee9c151d4177))
* **deps:** update rust crate serde to v1.0.206 ([88fe86c](https://github.com/FruitieX/tuya-mqtt/commit/88fe86c846026e3afddafd93d3f8a0549d22d8f6))
* **deps:** update rust crate serde to v1.0.207 ([794fc5b](https://github.com/FruitieX/tuya-mqtt/commit/794fc5b78802bbc41d796229dcb3c9873f20c48e))
* **deps:** update rust crate serde to v1.0.208 ([a7a777b](https://github.com/FruitieX/tuya-mqtt/commit/a7a777b19cb373b8d62146993b4fe95b4cf2006a))
* **deps:** update rust crate serde to v1.0.209 ([44f71d0](https://github.com/FruitieX/tuya-mqtt/commit/44f71d089e562357b22628f1933cd32798e56992))
* **deps:** update rust crate serde to v1.0.210 ([2271fec](https://github.com/FruitieX/tuya-mqtt/commit/2271fec7e681d7800daf013d4682b77efb2ad5dc))
* **deps:** update rust crate serde to v1.0.211 ([83b38cb](https://github.com/FruitieX/tuya-mqtt/commit/83b38cb9be1aa432bbe1aa2f7a925a541d78d417))
* **deps:** update rust crate serde to v1.0.213 ([6717f55](https://github.com/FruitieX/tuya-mqtt/commit/6717f550bbb3312f78639dba53deba208b892ed3))
* **deps:** update rust crate serde to v1.0.214 ([34a602a](https://github.com/FruitieX/tuya-mqtt/commit/34a602a34fa77ec4d649a84dc0b7a6efb149406d))
* **deps:** update rust crate serde to v1.0.215 ([#300](https://github.com/FruitieX/tuya-mqtt/issues/300)) ([fb98293](https://github.com/FruitieX/tuya-mqtt/commit/fb982935c06e6290cd55f4b6057d89316840d184))
* **deps:** update rust crate serde to v1.0.216 ([#313](https://github.com/FruitieX/tuya-mqtt/issues/313)) ([eb8e0a3](https://github.com/FruitieX/tuya-mqtt/commit/eb8e0a3489d375f45e28da73cae5be3c1b937920))
* **deps:** update rust crate serde to v1.0.217 ([#323](https://github.com/FruitieX/tuya-mqtt/issues/323)) ([547d3c4](https://github.com/FruitieX/tuya-mqtt/commit/547d3c4dfe9e12ac2ad619387c25a3a6e25e3777))
* **deps:** update rust crate serde_json to v1.0.111 ([3b154f8](https://github.com/FruitieX/tuya-mqtt/commit/3b154f85a55f042d48009c831fa0d4d347a1aae3))
* **deps:** update rust crate serde_json to v1.0.112 ([93dc74a](https://github.com/FruitieX/tuya-mqtt/commit/93dc74a89c4ee9d4f352c3bf171fd1c964b3b128))
* **deps:** update rust crate serde_json to v1.0.113 ([65b0825](https://github.com/FruitieX/tuya-mqtt/commit/65b082561cb9d514c1ff44a8b4fac7e5ce7d3734))
* **deps:** update rust crate serde_json to v1.0.114 ([611d905](https://github.com/FruitieX/tuya-mqtt/commit/611d905670c5b12bce2b9e92d5032b2335bd2473))
* **deps:** update rust crate serde_json to v1.0.115 ([95d2f6f](https://github.com/FruitieX/tuya-mqtt/commit/95d2f6fd31f8c48b4592c28bd2f18d464fa70710))
* **deps:** update rust crate serde_json to v1.0.116 ([c1ec4f9](https://github.com/FruitieX/tuya-mqtt/commit/c1ec4f9e7518c4198fc0bad7678adf660e13d3d9))
* **deps:** update rust crate serde_json to v1.0.117 ([5f3100e](https://github.com/FruitieX/tuya-mqtt/commit/5f3100e51be48edc0f2460d53650cad71e65ff2f))
* **deps:** update rust crate serde_json to v1.0.118 ([d0a5661](https://github.com/FruitieX/tuya-mqtt/commit/d0a56615eb474d6c40d1283fb3307d2c6c4abacb))
* **deps:** update rust crate serde_json to v1.0.119 ([fca1dd2](https://github.com/FruitieX/tuya-mqtt/commit/fca1dd2eeafcfaf6a1be717c1f97084bf63096a9))
* **deps:** update rust crate serde_json to v1.0.120 ([669d463](https://github.com/FruitieX/tuya-mqtt/commit/669d4633170b242db1ba2c1e1a13b6beaab54d64))
* **deps:** update rust crate serde_json to v1.0.121 ([84bbea5](https://github.com/FruitieX/tuya-mqtt/commit/84bbea5b10d5dc86c814cc1e516704d3f18203e3))
* **deps:** update rust crate serde_json to v1.0.122 ([a480cbe](https://github.com/FruitieX/tuya-mqtt/commit/a480cbe95da68e6a617ea3d059721466cfe41152))
* **deps:** update rust crate serde_json to v1.0.124 ([ef7131d](https://github.com/FruitieX/tuya-mqtt/commit/ef7131d30688aa97e1692bf167c52ebd3ffc4b77))
* **deps:** update rust crate serde_json to v1.0.125 ([cdee340](https://github.com/FruitieX/tuya-mqtt/commit/cdee340c56bac64a13635ed83a7bbc801b0348c3))
* **deps:** update rust crate serde_json to v1.0.127 ([3ba6db4](https://github.com/FruitieX/tuya-mqtt/commit/3ba6db4d1790f13847e29179193b5ebae0de39bf))
* **deps:** update rust crate serde_json to v1.0.128 ([799b541](https://github.com/FruitieX/tuya-mqtt/commit/799b54183bc190e5204c38c6944144cd47666f56))
* **deps:** update rust crate serde_json to v1.0.129 ([e54985d](https://github.com/FruitieX/tuya-mqtt/commit/e54985d2d8e3536f72bb3b647ab26fb927afb144))
* **deps:** update rust crate serde_json to v1.0.130 ([7cbc76e](https://github.com/FruitieX/tuya-mqtt/commit/7cbc76e6e849ad9cf59c4678abfbec21e489ead1))
* **deps:** update rust crate serde_json to v1.0.131 ([f354975](https://github.com/FruitieX/tuya-mqtt/commit/f354975d273d29b590c708831c6b48e000696dd1))
* **deps:** update rust crate serde_json to v1.0.132 ([a3f910d](https://github.com/FruitieX/tuya-mqtt/commit/a3f910d035ead8c45fab4810589fd6c127f21753))
* **deps:** update rust crate serde_json to v1.0.133 ([#302](https://github.com/FruitieX/tuya-mqtt/issues/302)) ([405980a](https://github.com/FruitieX/tuya-mqtt/commit/405980a501f981d08934cd3a7764710a44f1387a))
* **deps:** update rust crate serde_json to v1.0.134 ([#320](https://github.com/FruitieX/tuya-mqtt/issues/320)) ([8c26697](https://github.com/FruitieX/tuya-mqtt/commit/8c26697fc112d2d66e84e32ba717071a4e80cfb8))
* **deps:** update rust crate serde_json to v1.0.135 ([#328](https://github.com/FruitieX/tuya-mqtt/issues/328)) ([cdedcfc](https://github.com/FruitieX/tuya-mqtt/commit/cdedcfc4ddc3e74536073b416d7d28d8af9fb600))
* **deps:** update rust crate tokio to v1.36.0 ([5ca9607](https://github.com/FruitieX/tuya-mqtt/commit/5ca960799399848823bd20ab788be9104f316f38))
* **deps:** update rust crate tokio to v1.37.0 ([6a5254c](https://github.com/FruitieX/tuya-mqtt/commit/6a5254c1b65769798f98dbcc4bd5f4709ee549f4))
* **deps:** update rust crate tokio to v1.38.0 ([4e8c075](https://github.com/FruitieX/tuya-mqtt/commit/4e8c0753b5b5978ef4f010499c9d316a4ea99efa))
* **deps:** update rust crate tokio to v1.38.1 ([9ab18f2](https://github.com/FruitieX/tuya-mqtt/commit/9ab18f286bd22dcf52acdf067946b18951638f69))
* **deps:** update rust crate tokio to v1.39.1 ([ebb7aa2](https://github.com/FruitieX/tuya-mqtt/commit/ebb7aa26f41dbe8b68b2030449f6e28b2a9e6de5))
* **deps:** update rust crate tokio to v1.39.2 ([82f6d8f](https://github.com/FruitieX/tuya-mqtt/commit/82f6d8fb0b5d6fa24601b965b9b92b55edd6fec8))
* **deps:** update rust crate tokio to v1.39.3 ([801f665](https://github.com/FruitieX/tuya-mqtt/commit/801f6655ba38e8142a572a80f8636a8a62a4c310))
* **deps:** update rust crate tokio to v1.40.0 ([9bbca92](https://github.com/FruitieX/tuya-mqtt/commit/9bbca920b063300e042d7cf58e580e404042de75))
* **deps:** update rust crate tokio to v1.41.0 ([af8e78f](https://github.com/FruitieX/tuya-mqtt/commit/af8e78f4b16602a1e7088757b4a2c32c4d2df9ff))
* **deps:** update rust crate tokio to v1.41.1 ([#298](https://github.com/FruitieX/tuya-mqtt/issues/298)) ([62f5cfe](https://github.com/FruitieX/tuya-mqtt/commit/62f5cfe87e9cd6c70975de92eb5eb23de9af7400))
* **deps:** update rust crate tokio to v1.42.0 ([#310](https://github.com/FruitieX/tuya-mqtt/issues/310)) ([30018dc](https://github.com/FruitieX/tuya-mqtt/commit/30018dcbaeacc57d5246386f5255fbf475a7138b))
* **mqtt:** subscribe to custom topics asynchronously and handle errors during publishing ([32e7163](https://github.com/FruitieX/tuya-mqtt/commit/32e7163f9ce74951cf84648dc0f5ccbea4c491c3))

## [0.5.0](https://github.com/FruitieX/tuya-mqtt/compare/v0.4.2...v0.5.0) (2024-01-03)


### Features

* publish raw device values ([cc7ed44](https://github.com/FruitieX/tuya-mqtt/commit/cc7ed449f3cef069b2009569cee46370f0befe85))


### Bug Fixes

* **deps:** update rust crate anyhow to v1.0.76 ([5a72969](https://github.com/FruitieX/tuya-mqtt/commit/5a729699a0510b4e89c63473dfd75a6ec9022e9a))
* **deps:** update rust crate anyhow to v1.0.77 ([e48e6d3](https://github.com/FruitieX/tuya-mqtt/commit/e48e6d34ad23b6638de10d953ce3833163d630f7))
* **deps:** update rust crate anyhow to v1.0.78 ([4df8f84](https://github.com/FruitieX/tuya-mqtt/commit/4df8f84254aa289a37bc89255d8594b6d03d0cdb))
* **deps:** update rust crate anyhow to v1.0.79 ([c1a3b6e](https://github.com/FruitieX/tuya-mqtt/commit/c1a3b6e6cede2625eebf80e89d0b9ddf588fdd9f))
* **deps:** update rust crate config to v0.13.4 ([bee1bab](https://github.com/FruitieX/tuya-mqtt/commit/bee1bab1803b22dcc956f8a774ada3507ae236c7))
* **deps:** update rust crate env_logger to v0.10.1 ([fa7cc3e](https://github.com/FruitieX/tuya-mqtt/commit/fa7cc3e1d66ed3591bc2693ff2add6030f15ae4d))
* **deps:** update rust crate futures to v0.3.29 ([373afa3](https://github.com/FruitieX/tuya-mqtt/commit/373afa3d7dbe9ca9c86383a51d5206b63894bd28))
* **deps:** update rust crate futures to v0.3.30 ([26e0538](https://github.com/FruitieX/tuya-mqtt/commit/26e0538a4d2a3a202e0be73f0204195176a85a6c))
* **deps:** update rust crate serde to 1.0.190 ([4169211](https://github.com/FruitieX/tuya-mqtt/commit/416921175a8deafa2beab3ec02c0cda6ae70c2ad))
* **deps:** update rust crate serde to v1.0.192 ([6d79a20](https://github.com/FruitieX/tuya-mqtt/commit/6d79a203976426bca42872f3385a77176f385446))
* **deps:** update rust crate serde to v1.0.193 ([263eecb](https://github.com/FruitieX/tuya-mqtt/commit/263eecba8ec78ecd12cdb97f0dcc29981e7098ac))
* **deps:** update rust crate serde to v1.0.194 ([e255e5b](https://github.com/FruitieX/tuya-mqtt/commit/e255e5b1f0b19866b66463d18cfd72546d86ae74))
* **deps:** update rust crate serde_json to v1.0.108 ([365105a](https://github.com/FruitieX/tuya-mqtt/commit/365105a4420f5d10ad012335b229fc6f6e008870))
* **deps:** update rust crate serde_json to v1.0.109 ([6d53f18](https://github.com/FruitieX/tuya-mqtt/commit/6d53f181b96dc3e59a49f118697508f9894b7e61))
* **deps:** update rust crate serde_json to v1.0.110 ([e99dca9](https://github.com/FruitieX/tuya-mqtt/commit/e99dca9f5b7659c4fa88a0e368d90506077d4f46))
* **deps:** update rust crate tokio to v1.34.0 ([cf1baba](https://github.com/FruitieX/tuya-mqtt/commit/cf1babaac1f8d903642336ed7c5f4b4a09dade2d))
* **deps:** update rust crate tokio to v1.35.0 ([65eca38](https://github.com/FruitieX/tuya-mqtt/commit/65eca381ed3c41b354aebc3039b89dcf60ea99e8))
* **deps:** update rust crate tokio to v1.35.1 ([dad8f93](https://github.com/FruitieX/tuya-mqtt/commit/dad8f930591d958bd2f07eb777cedf2e786c11bd))

## [0.4.2](https://github.com/FruitieX/tuya-mqtt/compare/v0.4.1...v0.4.2) (2023-10-20)


### Bug Fixes

* **deps:** update all non-major dependencies ([57ee57b](https://github.com/FruitieX/tuya-mqtt/commit/57ee57b0424d03e3f59dc60e469e50f53f071087))
* **deps:** update all non-major dependencies ([1c81e9e](https://github.com/FruitieX/tuya-mqtt/commit/1c81e9e1e08d575123389182f2def5222e57442a))
* **deps:** update rust crate anyhow to 1.0.73 ([c08b9d2](https://github.com/FruitieX/tuya-mqtt/commit/c08b9d295a22d5db7b8c67cf5a9923d423f07577))
* **deps:** update rust crate anyhow to 1.0.74 ([b71f0e5](https://github.com/FruitieX/tuya-mqtt/commit/b71f0e53c58d0074b08b5e7bdaeac21ef62e9972))
* **deps:** update rust crate anyhow to 1.0.75 ([b580ab2](https://github.com/FruitieX/tuya-mqtt/commit/b580ab20abd4e922a1e799b86db75ac60bbab33b))
* **deps:** update rust crate log to 0.4.20 ([a321eb9](https://github.com/FruitieX/tuya-mqtt/commit/a321eb917e3a9e6d140ccbe423fda39cc03cf4c4))
* **deps:** update rust crate palette to 0.7.3 ([a7d05fa](https://github.com/FruitieX/tuya-mqtt/commit/a7d05fafa676cac34e0087653ff3f2025beb48c5))
* **deps:** update rust crate serde to 1.0.165 ([8e3cf76](https://github.com/FruitieX/tuya-mqtt/commit/8e3cf76f34f311aa7d67c14c5e98226f8c580e60))
* **deps:** update rust crate serde to 1.0.166 ([b2a477b](https://github.com/FruitieX/tuya-mqtt/commit/b2a477b62a15e18f2fed72b7cb7b95ed95453308))
* **deps:** update rust crate serde to 1.0.167 ([862127f](https://github.com/FruitieX/tuya-mqtt/commit/862127f07b22d95b3e97ad1827ac568bee2996c3))
* **deps:** update rust crate serde to 1.0.170 ([78191aa](https://github.com/FruitieX/tuya-mqtt/commit/78191aa4a6ba2a5407d5a63652aa3af7b4878f99))
* **deps:** update rust crate serde to 1.0.171 ([67371a9](https://github.com/FruitieX/tuya-mqtt/commit/67371a9158d500212f43277739e10c6f0330a561))
* **deps:** update rust crate serde to 1.0.181 ([1b1af2f](https://github.com/FruitieX/tuya-mqtt/commit/1b1af2f7555c3e6d2a68682318bfbb732aeca828))
* **deps:** update rust crate serde to 1.0.182 ([b02b991](https://github.com/FruitieX/tuya-mqtt/commit/b02b9916ad1ef92779b5382637f39b7d1445379b))
* **deps:** update rust crate serde to 1.0.183 ([2d029ed](https://github.com/FruitieX/tuya-mqtt/commit/2d029edcb081467f6b88828ffa29ac3afaa5d0aa))
* **deps:** update rust crate serde to 1.0.185 ([31c3361](https://github.com/FruitieX/tuya-mqtt/commit/31c33613f88f6f30f5e4bb3bc86dba0e173d7bc0))
* **deps:** update rust crate serde to 1.0.186 ([8306674](https://github.com/FruitieX/tuya-mqtt/commit/83066746aa120e2fdb663022065c99528a35a493))
* MQTT client re-subscribes on reconnect ([6e3152a](https://github.com/FruitieX/tuya-mqtt/commit/6e3152a1c2032caa147ff736615c41aee66fe11f))

## [0.4.1](https://github.com/FruitieX/tuya-mqtt/compare/v0.4.0...v0.4.1) (2023-06-26)


### Bug Fixes

* attempt reconnecting to mqtt after failure ([9ece428](https://github.com/FruitieX/tuya-mqtt/commit/9ece428590c9506d1328c0c9507ec8c3f34d7542))

## [0.4.0](https://github.com/FruitieX/tuya-mqtt/compare/v0.3.1...v0.4.0) (2023-06-16)


### ⚠ BREAKING CHANGES

* The color field structure has changed to accommodate more color modes.

### Features

* device capabilities ([91e5dd7](https://github.com/FruitieX/tuya-mqtt/commit/91e5dd7cc85e0325719f9abffda4e4dfa5ae5d22))


### Bug Fixes

* **deps:** update rust crate log to 0.4.18 ([4ef7414](https://github.com/FruitieX/tuya-mqtt/commit/4ef74145edeb56ab5732fef7d823731c0a563fd5))
* **deps:** update rust crate log to 0.4.19 ([5c664f8](https://github.com/FruitieX/tuya-mqtt/commit/5c664f86b42ac0c94b2fac186492f12dd39f5018))
* **deps:** update rust crate rumqttc to 0.22.0 ([0d21f76](https://github.com/FruitieX/tuya-mqtt/commit/0d21f763eda5ac46eb2bd0dfb74b79c9b64b5353))
* **deps:** update rust crate serde to 1.0.164 ([c3b8877](https://github.com/FruitieX/tuya-mqtt/commit/c3b8877eed60aaab4705259b46e12ba44fdc774b))
* include device name in error message ([9fbaf0d](https://github.com/FruitieX/tuya-mqtt/commit/9fbaf0d453ca3b79001ef05ce98337bef54fec6d))


### Miscellaneous Chores

* release 0.4.0 ([e44769f](https://github.com/FruitieX/tuya-mqtt/commit/e44769fd23bf1e4a8dca404bc13b32be0b5605d3))

## [0.3.1](https://github.com/FruitieX/tuya-mqtt/compare/v0.3.0...v0.3.1) (2023-05-25)


### Bug Fixes

* multiple device configurations were broken ([1dce99e](https://github.com/FruitieX/tuya-mqtt/commit/1dce99efcfc07b1a2f6e4dcee34f57d5deb085fe))

## [0.3.0](https://github.com/FruitieX/tuya-mqtt/compare/v0.2.0...v0.3.0) (2023-05-25)


### Features

* rewrite handling of tuya devices ([f2907bf](https://github.com/FruitieX/tuya-mqtt/commit/f2907bf76d3e36ab9234d80237564b4dd709df96))


### Bug Fixes

* **deps:** update rust crate palette to 0.7.2 ([d30df5e](https://github.com/FruitieX/tuya-mqtt/commit/d30df5e10d0eaac998cc4e8b8237f1b7ed53581c))

## 0.2.0 (2023-05-17)


### Miscellaneous Chores

* release 0.2.0 ([5a5f46f](https://github.com/FruitieX/tuya-mqtt/commit/5a5f46f3749d411d273e52882f5d18acd37322c6))
