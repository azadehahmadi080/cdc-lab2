# Notes

Team: Azadeh Ahmadi (solo)

**How to run my image:**
`IMAGE=ghcr.io/azadehahmadi080/cdc-lab2:<full commit SHA> docker compose up`
The three nodes listen on ports 8001, 8002 and 8003.
On a Mac with an Apple chip, add `DOCKER_DEFAULT_PLATFORM=linux/amd64` before the command.

**One design decision and why:**
Each node has one FIFO queue and one sender thread for every peer. The thread retries a message
until it arrives, and only then sends the next one. A node that is cut off does not block the
other peer. The order also stays the same, which the Chandy-Lamport snapshot needs: a marker
can never pass money that was sent before it.

**One bug I had, how I found it, and a link to the commit that fixed it:**
The Part 1 tests failed with `HTTP 404` on `POST /say`. I found it in the test output: the
starter server had no `/say` or `/log` yet. I fixed it in
https://github.com/azadehahmadi080/cdc-lab2/commit/e0e00ee
