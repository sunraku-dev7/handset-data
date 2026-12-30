# handset-data

Catalog feed and release shards for [Handset Store](https://github.com/sunraku-dev7/handset-store).

Published catalog files live on the `data` branch and are served through jsDelivr and raw GitHub mirrors.

The workflow runs every 6 hours:

- `shelf/`, for versions from 2.0.4, is built by [catalog-pipeline](https://github.com/sunraku-dev7/handset-store/tree/main/catalog-pipeline) in handset-store.
- The other files are for versions up to 2.0.3. `old/` builds them with the code and the app list 2.0.3 came out with.

## License and attribution

Published under **GPL-3.0** (see [LICENSE](LICENSE) and [NOTICE](NOTICE)).

This applies to `old/` and the files it builds: the catalog schema (`githubRepo`, `gitlabRepo`, `gitlabDomain`, `codebergRepo`, `releaseKeyword`) and baseline entries and descriptions are derived from [RookieEnough/Orion-Data](https://github.com/RookieEnough/Orion-Data) (GPL-3.0), originally inspired by [RookieEnough/Orion-Store](https://github.com/RookieEnough/Orion-Store).
