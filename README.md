# abyss

<p align="center">
    <em>A data collection and analytics service for League of Legends.</em>
</p>

<p align="center">
    <a href="https://github.com/braycarlson/abyss/actions/workflows/ci.yml"><img alt="ci" src="https://img.shields.io/github/actions/workflow/status/braycarlson/abyss/ci.yml?branch=main&amp;style=flat-square&amp;label=ci"></a>
    <a href="https://www.rust-lang.org"><img alt="rust" src="https://img.shields.io/badge/rust-2024-orange.svg?style=flat-square"></a>
    <a href="LICENSE"><img alt="license" src="https://img.shields.io/badge/license-MIT-blue.svg?style=flat-square"></a>
</p>

<br>

abyss starts from the ranked ladders and crawls the match histories of the players it finds. The matches are stored in PostgreSQL and aggregated by patch, queue, position and tier. An HTTP API returns the champion statistics, including builds, matchups and synergies.
