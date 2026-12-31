# Issue #832: the headless browser for the profiles end-to-end scenario, with
# its script library installed at build time from the committed lock, so a
# run fetches nothing from a package registry. Its build context is
# e2e/profileql. Published by .github/workflows/profileql-e2e-images.yml; the e2e
# stack pins the digest that workflow prints.
FROM mcr.microsoft.com/playwright:v1.66.1-noble@sha256:6e51ecafc37cbc4a35e851b5610767561f89e7f0de7d2e91032b74a24f854199

WORKDIR /opt/profileql
COPY package.json package-lock.json ./
RUN npm ci --no-audit --no-fund --ignore-scripts
