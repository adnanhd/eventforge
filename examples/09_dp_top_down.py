"""Top-down dynamic programming as push-mode dataflow.

Top-down DP starts from the problem and recursively decomposes it,
pushing partial results to subscribers. With eventforge's Eventful
channels, solving a subproblem fires an event that triggers all parents.

Example: edit distance between two strings.
"""

from eventforge import Eventful


def edit_distance(s, t):
    channels = {}
    memo = {}
    visited = set()
    n, m = len(s), len(t)
    pending_fires = []

    def get_channel(key):
        if key not in channels:
            channels[key] = Eventful()
        return channels[key]

    def cell_key(i, j):
        return "d_%d_%d" % (i, j)

    def request(i, j):
        key = cell_key(i, j)
        if key in visited:
            return
        visited.add(key)

        # Base cases
        if i == 0:
            memo[key] = j
            pending_fires.append((key, j))
            return
        if j == 0:
            memo[key] = i
            pending_fires.append((key, i))
            return

        cost = 0 if s[i - 1] == t[j - 1] else 1
        deps = [cell_key(i - 1, j), cell_key(i, j - 1), cell_key(i - 1, j - 1)]
        collected = {}

        def on_dep(val, _dep_key=None):
            if _dep_key in collected:
                return
            collected[_dep_key] = val
            if len(collected) == len(deps):
                result = min(
                    collected[deps[0]] + 1,
                    collected[deps[1]] + 1,
                    collected[deps[2]] + cost,
                )
                memo[key] = result
                get_channel(key).fire(result)

        for dk in deps:
            get_channel(dk).subscribe(lambda val, _dk=dk: on_dep(val, _dep_key=_dk))

        for dk in deps:
            di, dj = map(int, dk[2:].split("_"))
            request(di, dj)

    request(n, m)

    # Fire base cases after all subscriptions are in place
    for key, val in pending_fires:
        get_channel(key).fire(val)

    return memo[cell_key(n, m)]


def main():
    cases = [
        ("kitten", "sitting", 3),
        ("saturday", "sunday", 3),
        ("", "abc", 3),
        ("abc", "abc", 0),
        ("intention", "execution", 5),
    ]
    for s, t, expected in cases:
        dist = edit_distance(s, t)
        print("edit_distance(%r, %r) = %d (expected %d)" % (s, t, dist, expected))
        assert dist == expected, "mismatch: got %d" % dist
    print("Top-down DP (push-mode) verified.")


if __name__ == "__main__":
    main()
