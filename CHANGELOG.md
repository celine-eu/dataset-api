# CHANGELOG

<!-- version list -->

## v1.12.1 (2026-12-22)

### Bug Fixes

- **deps**: Anyio and certifi to their CVE-fixed releases
  ([`c02eae2`](https://github.com/celine-eu/dataset-api/commit/c02eae264fb5599c2285b1950c3c7f3426f1cf62))


## v1.12.0 (2026-12-10)

### Features

- Add output renderer plugin
  ([`ebed259`](https://github.com/celine-eu/dataset-api/commit/ebed2595da43416d07214621a58b38cac7fe7c98))

- Backend options for plugins and public plugin helpers in celine.dataset.ext
  ([`73ac750`](https://github.com/celine-eu/dataset-api/commit/73ac7505c09696779a1af9566777020e953206f5))


## v1.11.0 (2026-10-19)

### Bug Fixes

- **cli**: A refused catalogue import prints the response body naming each refused dataset
  ([`6eb61b5`](https://github.com/celine-eu/dataset-api/commit/6eb61b500fac43b0785adc81f91bec7f335ed603))

### Chores

- Celine-utils 2.8.0
  ([`688fb74`](https://github.com/celine-eu/dataset-api/commit/688fb74b9685680aec05d7596dfa53567bf904a5))

### Features

- Generic owners registry; the export task is generic, deployment wiring is local
  ([`4163e43`](https://github.com/celine-eu/dataset-api/commit/4163e437019f58a31c8d476c30621c8e4378f421))

- Governance:validate gates the export; comments state their reasons
  ([`bc5d3c3`](https://github.com/celine-eu/dataset-api/commit/bc5d3c3e4c139b42afbbc179ae6198cf1f4447cd))

- Normalize use of env CELINE_POLICIES*
  ([`e31005c`](https://github.com/celine-eu/dataset-api/commit/e31005c855dc09955c188cd879e631e9c6d379d2))

- The export stops on a missing row-policy layer; ADR-0003, unit tests and docs match the two layers
  ([`be442be`](https://github.com/celine-eu/dataset-api/commit/be442be0a9dc2ca3f782e8cc5485281a76bff32b))

- Through an agreement, the consumer's organization reads its own rows only
  ([`bb8fd23`](https://github.com/celine-eu/dataset-api/commit/bb8fd23b0883e733e5ec6faee5343e1055708de9))

- Two-layer row policy, deny by default; open requires authentication
  ([`59aca43`](https://github.com/celine-eu/dataset-api/commit/59aca43f705219da0c51d9a19ee4e43e4c665230))

### Testing

- **cli**: The import-catalogue tests stub the module's httpx, not the shared httpx.Client, so each
  file passes on its own
  ([`99f8a7f`](https://github.com/celine-eu/dataset-api/commit/99f8a7fd8cae16785d9426d5427c82972eb31b30))


## v1.10.0 (2026-10-08)

### Bug Fixes

- Add alembic shim
  ([`84d8512`](https://github.com/celine-eu/dataset-api/commit/84d85126e37f6d58f68d3eb8bf8f6b6ebc64ea50))

- Correct DID comments
  ([`4513dcc`](https://github.com/celine-eu/dataset-api/commit/4513dccef5a4e5f72d4f7e2276749e36b6a0e371))

- Extend filtering words, fix aggregation construct bug
  ([`2a0e0a6`](https://github.com/celine-eu/dataset-api/commit/2a0e0a622dc7300d8d8e4b7a5d76b81ab7650d3e))

- Improve docs, fix error return codes
  ([`ccb8d12`](https://github.com/celine-eu/dataset-api/commit/ccb8d1208002d328cd92f1fc92c17c4970889918))

- Resolve table references per scope in the query parser
  ([`66c0292`](https://github.com/celine-eu/dataset-api/commit/66c02929a0c414434f174a9bf6f2fa788d5ae5cb))

- Write one audit record per dataset read
  ([`d059870`](https://github.com/celine-eu/dataset-api/commit/d059870cb02c26a9b982cd890596d1ad6cf880f7))

### Chores

- Upgrade celine-sdk to 2.0.0
  ([`efc6381`](https://github.com/celine-eu/dataset-api/commit/efc6381d31f40f06ad69b1e22f70eb310b04ded0))

### Documentation

- Up readme
  ([`56abfdc`](https://github.com/celine-eu/dataset-api/commit/56abfdc7277917020d51616c535b28933156a0e0))

- Update code docs
  ([`f4ab05a`](https://github.com/celine-eu/dataset-api/commit/f4ab05a958c72606f42d9fd0d50ef9e30824da5c))

### Features

- Add EDS layer
  ([`24ebdc8`](https://github.com/celine-eu/dataset-api/commit/24ebdc876d1e47eb5a9f5a5f6be540170416a0ea))

- An organization reads only its own rows; an unscoped internal dataset is closed to organizations
  ([`3a34bcc`](https://github.com/celine-eu/dataset-api/commit/3a34bcc72d3e277969836f71e30acb50d2c3c2a8))

- Audit dataset reads and refusals, serve api docs in dev only
  ([`7089f50`](https://github.com/celine-eu/dataset-api/commit/7089f50b20e4dea15adaa60e9e0ddbab69bf4678))

- Carry the connector's decision_ref into the audit record and QueryExecuted
  ([`8f33d71`](https://github.com/celine-eu/dataset-api/commit/8f33d71c0feb5e7f093a681c61adbc623825f923))

- Improve row filter, review allowlist funcitons
  ([`a1e5b9a`](https://github.com/celine-eu/dataset-api/commit/a1e5b9aea495d1d71180b9a08a0469b38521c640))

- Review auth on EDS
  ([`bc665b5`](https://github.com/celine-eu/dataset-api/commit/bc665b523e838a58c5185fdcb35621a8316e22c9))

- Review governance
  ([`b6a5506`](https://github.com/celine-eu/dataset-api/commit/b6a550636cdf5e264a0756c8f6013b29aae9bd3d))

- The catalogue import refuses a row filter naming a column its table lacks, and a refused import
  changes nothing
  ([`9dc1f4c`](https://github.com/celine-eu/dataset-api/commit/9dc1f4c9861cda5726d035bfe75a8e92cd4aab99))

### Testing

- Accept any celine-sdk floor from 1.21.0 up, and drop the release TODOs now that 2.0.0 ships them
  ([`c1b4875`](https://github.com/celine-eu/dataset-api/commit/c1b48750aede6167cff0b1e0422159b57ed16c36))

- Add multi instance tests
  ([`e799e04`](https://github.com/celine-eu/dataset-api/commit/e799e04e526b99c5949f430075c67ae3f2fb7fc2))

- The organization matrix against a running instance, two communities and real tokens
  ([`dbe9fb6`](https://github.com/celine-eu/dataset-api/commit/dbe9fb69748eacfd6c03089864261ff39405803f))


## v1.9.0 (2026-09-09)

### Bug Fixes

- Correct catalogue views and jsonld handling
  ([`517e81a`](https://github.com/celine-eu/dataset-api/commit/517e81a77fc955a32b277fb0495fa970cff32833))

- Correct dcat merge
  ([`068c61b`](https://github.com/celine-eu/dataset-api/commit/068c61b184e531602c6f270c8b5bd26c78965e0a))

- Correct failing tests
  ([`581712a`](https://github.com/celine-eu/dataset-api/commit/581712af12ce5bacd1826e0af3a5dc051aa727ce))

- Pre-ping and recycle pooled connections; log driver errors
  ([`bfcda44`](https://github.com/celine-eu/dataset-api/commit/bfcda44a0b343afdfe5492327ee6da1a4431c429))

### Chores

- Clean up
  ([`6f3ddff`](https://github.com/celine-eu/dataset-api/commit/6f3ddffa77f666e0085357a7829215916e9fa44d))

- Correct DCAT tests
  ([`83c60e8`](https://github.com/celine-eu/dataset-api/commit/83c60e86a75dd350adab44dcecbe4771eb9c3906))

- Rm dump yaml
  ([`697d3eb`](https://github.com/celine-eu/dataset-api/commit/697d3eb62922eb09ab0bc06a5a994695e14c235d))

- Update deps
  ([`ed6919a`](https://github.com/celine-eu/dataset-api/commit/ed6919ae4b16723101ccb92e25c3d6985c9bbadd))

- Update harness
  ([`bd10100`](https://github.com/celine-eu/dataset-api/commit/bd101002199daecc7a8de9bfe10629f19536dedd))

- Update refs
  ([`b663db1`](https://github.com/celine-eu/dataset-api/commit/b663db1203894db1fe55c7d3b55ca1b517b09d2c))

- Upgrade dependabot packagas
  ([`e109fe9`](https://github.com/celine-eu/dataset-api/commit/e109fe9ce456591a7b5327affccbd8c52e4c421a))

- Upgrade dependencies
  ([`5c91423`](https://github.com/celine-eu/dataset-api/commit/5c91423b81c5e14be5ba85420ae41b60a8c41c92))

- Upgrade deps
  ([`0356553`](https://github.com/celine-eu/dataset-api/commit/035655375a56619b941839700610a09a093ba8b2))

- Uv run on cmd exec
  ([`e7ff86f`](https://github.com/celine-eu/dataset-api/commit/e7ff86fb7d731c74198da4110a8341b0c894059e))

### Features

- Add EDR gate on dataspace.exposed
  ([`525ca51`](https://github.com/celine-eu/dataset-api/commit/525ca51cbb9f54c2ffcc04f4243e284ee716bd39))

- Add feedback on data access
  ([`ccbf441`](https://github.com/celine-eu/dataset-api/commit/ccbf441d6d4bb72e900d976f39888d8bb58b01fa))

- Add local override
  ([`6e0869b`](https://github.com/celine-eu/dataset-api/commit/6e0869b5dc4babb05bdea5baaf1038a405434213))

- Add vocabulary enspoint
  ([`093a461`](https://github.com/celine-eu/dataset-api/commit/093a4619ad73c913bf5bf02017220e3368aa60f1))

- Expose SHACL validation endpoint
  ([`8500a40`](https://github.com/celine-eu/dataset-api/commit/8500a404b2a0ff430f9e8b7f2abd55d85fde6e68))

- Improve conformance checks against ontologies
  ([`1a82f5f`](https://github.com/celine-eu/dataset-api/commit/1a82f5f9bb77174a1e068472916085d1d444e926))

- Integrate principal lookup to row_filter handling
  ([`3a65918`](https://github.com/celine-eu/dataset-api/commit/3a659180d4a2a4861ed2a8f3fb284166bd6304ef))

- Review edr integration
  ([`b15649c`](https://github.com/celine-eu/dataset-api/commit/b15649c84eb4e6f0968e872363490cad23a91fb8))

- Review module system
  ([`7de61e8`](https://github.com/celine-eu/dataset-api/commit/7de61e81e622cea1e4246188df4f84380bc102b4))

- Revise PEP implementation and integration to ds
  ([`18bc5d5`](https://github.com/celine-eu/dataset-api/commit/18bc5d55e69615e9d4c1fa9b03dee61f70bf1e08))

- Upgrade ontologies ref
  ([`f64e3b1`](https://github.com/celine-eu/dataset-api/commit/f64e3b199405ede3016e9268f635c07dc32fd67e))

- Use utils governance library for parsing
  ([`cf4a0dd`](https://github.com/celine-eu/dataset-api/commit/cf4a0dd5a0936996673b2710b14762da7aef80e8))


## v1.8.0 (2026-07-02)

### Chores

- Update docs
  ([`513a612`](https://github.com/celine-eu/dataset-api/commit/513a612c898ef70cbd0eb7c21d3251a503529cfe))

- Update docs
  ([`1eb20b7`](https://github.com/celine-eu/dataset-api/commit/1eb20b7c09ff6e3b920846f3b2a68978d60d340b))

- Upgrade celine-sdk to 1.12.1
  ([`16eff2e`](https://github.com/celine-eu/dataset-api/commit/16eff2ea02f22f7f2660bca5ae3b69b919f5ddd3))

- Upgrade celine-sdk to 1.13.0
  ([`f59e63e`](https://github.com/celine-eu/dataset-api/commit/f59e63e09c6520868c20233dfa6487d01cb94236))

- **deps**: Bump fastapi from 0.128.0 to 0.136.1
  ([`e2d7131`](https://github.com/celine-eu/dataset-api/commit/e2d7131f7a78cb5c0aa426150b1c68330b5052fa))

- **deps**: Bump pydantic-settings from 2.12.0 to 2.13.1
  ([`32d78d9`](https://github.com/celine-eu/dataset-api/commit/32d78d9e8518e20a87b44d5a842cdccccb6a25cf))

- **deps**: Bump rdflib from 7.5.0 to 7.6.0
  ([`167e3c6`](https://github.com/celine-eu/dataset-api/commit/167e3c6f8eba555793905dbba1b9bdfde78902ad))

- **deps**: Bump sqlglot from 28.6.0 to 30.1.0
  ([`4033487`](https://github.com/celine-eu/dataset-api/commit/4033487a594a228e833ec78ee45db4eab53e05a0))

- **deps-dev**: Bump the development-dependencies group across 1 directory with 2 updates
  ([`96759a4`](https://github.com/celine-eu/dataset-api/commit/96759a4488f00d676cf92436329e25e0a7555948))

### Continuous Integration

- Bump the actions group across 1 directory with 2 updates
  ([`8f77eac`](https://github.com/celine-eu/dataset-api/commit/8f77eac767337adaf510fe2b011247e7d2320cf4))

### Features

- Use sdk group extraction
  ([`e474d42`](https://github.com/celine-eu/dataset-api/commit/e474d42a7bcedda014218daea251d68a6b1fa9f6))


## v1.7.2 (2026-04-27)

### Bug Fixes

- Add Tuple
  ([`e40c808`](https://github.com/celine-eu/dataset-api/commit/e40c8087c51f9b774c2534a116b7d91559fe836a))


## v1.7.1 (2026-04-27)

### Bug Fixes

- Count nodes per query
  ([`6450706`](https://github.com/celine-eu/dataset-api/commit/64507066a280ace66847e0b20ccc142c84cb3acf))


## v1.7.0 (2026-04-27)

### Chores

- Upgrade celine-sdk to 1.12.0
  ([`bd2850b`](https://github.com/celine-eu/dataset-api/commit/bd2850b8dde913680bfcf4ceb3f93f017a48daee))

### Features

- Add governance override logic
  ([`3967fd7`](https://github.com/celine-eu/dataset-api/commit/3967fd7540d36e93b9422d666480f7514973a2d1))


## v1.6.4 (2026-04-22)

### Bug Fixes

- Add ST_Transform
  ([`82714be`](https://github.com/celine-eu/dataset-api/commit/82714be7586bac81815095c7a773983d29866edb))


## v1.6.3 (2026-04-22)

### Bug Fixes

- Add skip_count option, allow more st_* SQL functions
  ([`9452731`](https://github.com/celine-eu/dataset-api/commit/945273187b3f01e099226c90fc0844453719a969))

### Chores

- Upgrade celine-sdk to 1.11.0
  ([`bb360cb`](https://github.com/celine-eu/dataset-api/commit/bb360cbc345a4185168415fc55d17c3b1a97aff6))


## v1.6.2 (2026-04-21)

### Bug Fixes

- Increase default timeout
  ([`bdd4e8c`](https://github.com/celine-eu/dataset-api/commit/bdd4e8c3d6541cdbcfee794e0e98be9687a13a5e))


## v1.6.1 (2026-04-21)

### Bug Fixes

- Add configurable query timeout
  ([`2663d17`](https://github.com/celine-eu/dataset-api/commit/2663d177ea7c1b51cb7c0d76cf2e745db57de186))

### Chores

- Add comments to onwers
  ([`275bef6`](https://github.com/celine-eu/dataset-api/commit/275bef65d053a963a7b4f504d2af1927b3264a90))


## v1.6.0 (2026-04-16)

### Bug Fixes

- Allow scoped client to bypass row filter
  ([`e5065d9`](https://github.com/celine-eu/dataset-api/commit/e5065d9394caf7a7d0e09207289c7e6f409b1111))

- Allow tautological queries (1=1)
  ([`d853cb5`](https://github.com/celine-eu/dataset-api/commit/d853cb5f8f2a040ba5b83e4db0d24a7d73a69659))

### Chores

- Update owners
  ([`3919a63`](https://github.com/celine-eu/dataset-api/commit/3919a632fc47854e72344a9cb65f57ed55a2258b))

- Update sample owners
  ([`1d9fa2b`](https://github.com/celine-eu/dataset-api/commit/1d9fa2bc214f406f570192924f3bf27673f717ce))

- Upgrade celine-sdk to 1.10.0
  ([`0126265`](https://github.com/celine-eu/dataset-api/commit/0126265749e1f284fb9af1d6d228b75a21843190))

- Upgrade celine-sdk to 1.6.0
  ([`cfa8c07`](https://github.com/celine-eu/dataset-api/commit/cfa8c074e4b31d239ac09e7170874effbdb39a93))

- Upgrade celine-sdk to 1.7.0
  ([`8df28dd`](https://github.com/celine-eu/dataset-api/commit/8df28dd779b98f8ee7dd88b601b9776072f6f9c9))

- Upgrade celine-sdk to 1.8.0
  ([`ec210d3`](https://github.com/celine-eu/dataset-api/commit/ec210d31d1553f446bbc2a7b124dd6a61805c8f5))

- Upgrade celine-sdk to 1.9.0
  ([`1469aac`](https://github.com/celine-eu/dataset-api/commit/1469aac31c56c23b66430580ee8910b70eb7d585))

### Features

- Allow more sql function
  ([`47b6bd9`](https://github.com/celine-eu/dataset-api/commit/47b6bd95b299706fd5070b6612df924446f8d45f))


## v1.5.0 (2026-04-03)

### Bug Fixes

- Uniform expose flag, add owners.yaml support, review DataspaceConfig
  ([`657ef78`](https://github.com/celine-eu/dataset-api/commit/657ef78a4e22032579008a9366eceb5da3698fdd))

### Chores

- Upgrade celine-sdk to 1.5.0
  ([`15dd734`](https://github.com/celine-eu/dataset-api/commit/15dd734de758718e248bccf403fa1ba3bc7757e2))

- **deps**: Bump the runtime-dependencies group across 1 directory with 4 updates
  ([`528e42e`](https://github.com/celine-eu/dataset-api/commit/528e42ee4cac3a3a80c3244506e93739fc4a6e04))

- **deps-dev**: Bump the development-dependencies group across 1 directory with 3 updates
  ([`16db176`](https://github.com/celine-eu/dataset-api/commit/16db1766a6afc7089c363246cfe6930506c765d0))

### Features

- Add compliant dssc catalogue, add EDC key handling
  ([`e484727`](https://github.com/celine-eu/dataset-api/commit/e48472720c08de9ef8920c69ccc8c6c41ce2c528))

- Refactor owners. Add time function to SQL AST
  ([`a017a3b`](https://github.com/celine-eu/dataset-api/commit/a017a3b774b87962d38b56550434178d7aea5cf8))


## v1.4.0 (2026-03-23)

### Chores

- Add gov import/export cli
  ([`f2776a1`](https://github.com/celine-eu/dataset-api/commit/f2776a1ffd3fb41a21f37eae72f4afa395425297))

- Upgrade celine-sdk to 1.4.3
  ([`17e6d8e`](https://github.com/celine-eu/dataset-api/commit/17e6d8eaa7258ad8bf8204a2137b9c3c98dfd6b7))

### Features

- Add catalogue load directly from governance.yaml
  ([`f5e8fe5`](https://github.com/celine-eu/dataset-api/commit/f5e8fe536c64ccfeb296684b5c32ef0ffa39bbde))


## v1.3.4 (2026-03-06)

### Bug Fixes

- Review token passing in row filter
  ([`05bec51`](https://github.com/celine-eu/dataset-api/commit/05bec510f47393dcb5b3a3feda414169cfe71a9a))


## v1.3.3 (2026-03-06)

### Bug Fixes

- Policies allowed reason label is misleading
  ([`de44943`](https://github.com/celine-eu/dataset-api/commit/de449435476d0d837fa49eae34faab5dfa2f77ce))


## v1.3.2 (2026-03-06)

### Bug Fixes

- Handle 3 parts ds reference
  ([`cdfaf74`](https://github.com/celine-eu/dataset-api/commit/cdfaf74d60c5c11b0dbd34a222044d273530f440))


## v1.3.1 (2026-03-06)

### Bug Fixes

- Improve ds normalization
  ([`ca84159`](https://github.com/celine-eu/dataset-api/commit/ca84159c31c4d4f1ea502dc4e08e57e4daf0bc3b))


## v1.3.0 (2026-03-06)

### Features

- Split catalogue vs datasets connection
  ([`f75a452`](https://github.com/celine-eu/dataset-api/commit/f75a452f9652ac114f09c8e08afe0becf90e4679))


## v1.2.0 (2026-03-06)

### Features

- Add row filter handling via CLI
  ([`20fad6c`](https://github.com/celine-eu/dataset-api/commit/20fad6cfb8f18c6cb45d64b416dcad0778b8b2fc))


## v1.1.3 (2026-03-03)

### Bug Fixes

- Drop duplicates
  ([`c988d1b`](https://github.com/celine-eu/dataset-api/commit/c988d1bb76d75196b640297ac396050ad853807a))


## v1.1.2 (2026-03-03)

### Bug Fixes

- Bump
  ([`31cdd6b`](https://github.com/celine-eu/dataset-api/commit/31cdd6b26af39ffc1c12278a210138029713ef07))


## v1.1.1 (2026-03-02)

### Bug Fixes

- Compose healthcheck
  ([`78682bc`](https://github.com/celine-eu/dataset-api/commit/78682bc307bb7692d21034b27868fa7b9bb8631a))

- Update docker setup
  ([`9806fc6`](https://github.com/celine-eu/dataset-api/commit/9806fc604bbbd60933004008a47606d4f23cda0a))


## v1.1.0 (2026-02-26)

### Bug Fixes

- Add extra exp, improve regexp for multi statement check, use is_service_client from sdk
  ([`fc0d4c1`](https://github.com/celine-eu/dataset-api/commit/fc0d4c176ae64145d2e072a9e1a84281c816467e))

- Include templates in package
  ([`4024be1`](https://github.com/celine-eu/dataset-api/commit/4024be125cd093766687c0f3c840ec813a7c616f))

- Refactor, review api
  ([`31078f5`](https://github.com/celine-eu/dataset-api/commit/31078f5f33af728d1fb46b29da38265044c62778))

- Use regex pattern to determine XSD content for files without file extension
  ([`3d16b8c`](https://github.com/celine-eu/dataset-api/commit/3d16b8c70465771d65c088960c2a89cb157d9103))

- Use resolved URL for determining file name (useful in case of redirects)
  ([`03a3308`](https://github.com/celine-eu/dataset-api/commit/03a330821ce93981a50422b127319ea7cb72d281))

### Chores

- Add debugger, logging
  ([`d38ddc3`](https://github.com/celine-eu/dataset-api/commit/d38ddc3b5e69a84eb17baf3231be5c7bfd616ccf))

- Add dumpster
  ([`e644b8a`](https://github.com/celine-eu/dataset-api/commit/e644b8a16bac6b65f829a6b3ef4f0e7d5b8dddb5))

- Add pkg permissions
  ([`1dc4c8b`](https://github.com/celine-eu/dataset-api/commit/1dc4c8bf2a48079d848acbbd6c51cf6415d43d17))

- Cleanup
  ([`f6dce97`](https://github.com/celine-eu/dataset-api/commit/f6dce97337ac242ecd840c792168819bd216df1c))

- Fix docker build, add alembic, add compose deps
  ([`af9a3a7`](https://github.com/celine-eu/dataset-api/commit/af9a3a7492cd41ed3e343d8c7a4d8720686bc3a8))

- Move ontologies to dedicated repo https://github.com/celine-eu/ontologies
  ([`7653259`](https://github.com/celine-eu/dataset-api/commit/76532596ffbeca5bffacce39dab8ace3c5d33b9f))

- Move to src/
  ([`a5004fc`](https://github.com/celine-eu/dataset-api/commit/a5004fcb4823675670a8bc96e32f7a616dc17ea3))

- Review packaging and docker setup
  ([`2738fd0`](https://github.com/celine-eu/dataset-api/commit/2738fd0a585a661580312d8093ab1cb87b6e90e8))

- Run uvcorn from venv
  ([`8c2db9a`](https://github.com/celine-eu/dataset-api/commit/8c2db9a34d1f1b40be968e254d5c681cb668cf33))

- Update taskfile
  ([`75feb15`](https://github.com/celine-eu/dataset-api/commit/75feb15a01100776bd02ab3baadab325af4e2a50))

- Upgrade celine-sdk
  ([`29d1d66`](https://github.com/celine-eu/dataset-api/commit/29d1d66511736ae8f3d60b0dfd74e3da6109f3c2))

- Upgrade celine-sdk
  ([`154b29e`](https://github.com/celine-eu/dataset-api/commit/154b29ed5bcd86e455e7f757796d63f422fcb1d9))

- Upgrade taskfile with setup
  ([`dffbe29`](https://github.com/celine-eu/dataset-api/commit/dffbe290687e568a4d467f4bea1b4b1d4bfe92da))

- Versioned ontology, review modelling to adopt PECO,SAREF,BIGG. added Scenario and Snapshot for
  simulation model.
  ([`df0afb9`](https://github.com/celine-eu/dataset-api/commit/df0afb976eda6c5978448d4684fea74dd318d6d0))

- **deps**: Bump alembic from 1.17.2 to 1.18.1
  ([`9a65328`](https://github.com/celine-eu/dataset-api/commit/9a65328b289d4a42f4923e84433ea4b37b520296))

- **deps**: Bump fastapi from 0.124.0 to 0.128.0
  ([`b241253`](https://github.com/celine-eu/dataset-api/commit/b24125344108ccec4a7ed7fef60882ceb2032e27))

- **deps**: Bump sqlglot from 28.1.0 to 28.3.0
  ([`ffd180e`](https://github.com/celine-eu/dataset-api/commit/ffd180e3ca59268a05a5c793f5ec7a8986b367d3))

- **deps**: Bump sqlglot from 28.3.0 to 28.6.0
  ([`535b19e`](https://github.com/celine-eu/dataset-api/commit/535b19e03b45e89cc7ed73492a08108b2b00bca2))

- **deps**: Bump the runtime-dependencies group across 1 directory with 2 updates
  ([`4c5d953`](https://github.com/celine-eu/dataset-api/commit/4c5d953536689b44e17eb5a80486aada7849d52c))

- **deps**: Bump typer from 0.20.0 to 0.21.1
  ([`dee2c70`](https://github.com/celine-eu/dataset-api/commit/dee2c70e6a18bbe215947257ec687fac544de970))

- **deps-dev**: Bump hypothesis in the development-dependencies group
  ([`f016112`](https://github.com/celine-eu/dataset-api/commit/f01611289ada22d84c2a071aaa4942f850c8354a))

- **deps-dev**: Bump the development-dependencies group across 1 directory with 2 updates
  ([`024fabe`](https://github.com/celine-eu/dataset-api/commit/024fabe58ab17151673ac7bf14dfdbb30c995abf))

### Continuous Integration

- Bump the actions group with 2 updates
  ([`5bceda3`](https://github.com/celine-eu/dataset-api/commit/5bceda3450142e17b92b5f7e2d437b2b8b358e92))

### Features

- Add full query parsing support
  ([`3befd61`](https://github.com/celine-eu/dataset-api/commit/3befd61357bb6a382a6972f518bbd873ee40723b))

- Add html views
  ([`d27df3d`](https://github.com/celine-eu/dataset-api/commit/d27df3dfd6bf2c95c218d4cfabebf5b9b698d099))

- Add postgres export, integate policies
  ([`28e6780`](https://github.com/celine-eu/dataset-api/commit/28e678030399ceaeb54c8ef8af3657971fdaca4b))

- Add row filters engine
  ([`7131140`](https://github.com/celine-eu/dataset-api/commit/7131140af3b37c49d553a1829e5d8acce5d875f5))

- Add user column filter
  ([`b3dae7e`](https://github.com/celine-eu/dataset-api/commit/b3dae7e672f6e46d597c37083f60b807c6f68c59))

- Check for table and remove unexistant in catalogue import
  ([`f8f4819`](https://github.com/celine-eu/dataset-api/commit/f8f48199da1a87b2cec526670ca42cecfca5a9a0))

- Integrate policy
  ([`e44c7c3`](https://github.com/celine-eu/dataset-api/commit/e44c7c3f2937b1d2e48d32eebcd5580776c79290))

- Migrate policies to repo, integate local client
  ([`e29e821`](https://github.com/celine-eu/dataset-api/commit/e29e8213ae86e50650944305de36c122c008bf3e))

- More SQL testing coverage (injection, fuzzy)
  ([`a0ebe46`](https://github.com/celine-eu/dataset-api/commit/a0ebe46bdeef979306ee884ef5072b50c3aed462))

- Refactor, drop ast traversing, use query validation
  ([`4cfeb9f`](https://github.com/celine-eu/dataset-api/commit/4cfeb9f6a8ef6a3bf02247696f0002fa93a5f4e6))

- Revire OPA call
  ([`2288910`](https://github.com/celine-eu/dataset-api/commit/2288910dfe6e8e0af62114ba45dbb69807f64cd4))


## v1.0.0 (2025-12-17)

- Initial Release
