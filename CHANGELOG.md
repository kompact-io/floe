# Changelog

## 0.1.2

- First prebuilt binary release via GitHub Releases. No API changes.

## 0.1.1

- client: `submit_tx::Error::Rejected` now carries a typed `cause`, plus new `Busy`; map with `Rejection::of`. Breaking for matchers. Deploy the server first.
