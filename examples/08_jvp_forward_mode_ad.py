"""JVP (forward-mode AD) as push-mode dataflow.

Forward-mode AD pushes tangent vectors FORWARD from inputs to outputs,
just like eventforge's MessageQueue pushes events forward to subscribers.
Each node fires its tangent as soon as its inputs arrive.

Computes directional derivatives of f(x, y) = (x*y + sin(x)) * exp(y)
using numpy, seeding dx=1, dy=0 to get df/dx, then dx=0, dy=1 for df/dy.
"""

import numpy as np

from eventforge import MessageQueue


def jvp(x_val, y_val, dx, dy):
    """Compute f and df via forward-mode AD (JVP), push-mode."""
    q = MessageQueue()
    state = {}

    # Barrier helper: fire when all deps ready
    def barrier(deps, target):
        ready = {d: False for d in deps}
        def check(dep):
            ready[dep] = True
            if all(ready.values()):
                q.fire(target)
        return check

    # a = x*y => da = dx*y + x*dy
    ab_barrier = barrier(["a_done", "b_done"], "add_ready")

    @q.on("start")
    def push_mul(msg):
        state["a"] = x_val * y_val
        state["da"] = dx * y_val + x_val * dy
        q.fire("a_done")

    @q.on("a_done")
    def a_barrier(msg):
        ab_barrier("a_done")

    # b = sin(x) => db = cos(x)*dx
    @q.on("start")
    def push_sin(msg):
        state["b"] = np.sin(x_val)
        state["db"] = np.cos(x_val) * dx
        q.fire("b_done")

    @q.on("b_done")
    def b_barrier(msg):
        ab_barrier("b_done")

    # c = a + b => dc = da + db
    cd_barrier = barrier(["c_done", "d_done"], "final_ready")

    @q.on("add_ready")
    def push_add(msg):
        state["c"] = state["a"] + state["b"]
        state["dc"] = state["da"] + state["db"]
        q.fire("c_done")

    @q.on("c_done")
    def c_barrier(msg):
        cd_barrier("c_done")

    # d = exp(y) => dd = exp(y)*dy
    @q.on("start")
    def push_exp(msg):
        state["d"] = np.exp(y_val)
        state["dd"] = state["d"] * dy
        q.fire("d_done")

    @q.on("d_done")
    def d_barrier(msg):
        cd_barrier("d_done")

    # f = c * d => df = dc*d + c*dd
    @q.on("final_ready")
    def push_final(msg):
        state["f"] = state["c"] * state["d"]
        state["df"] = state["dc"] * state["d"] + state["c"] * state["dd"]
        q.fire("done")

    # Push!
    q.fire("start")
    return state["f"], state["df"]


def main():
    x, y = 1.5, 2.0
    f_fn = lambda x, y: (x * y + np.sin(x)) * np.exp(y)
    eps = 1e-7

    # df/dx via JVP with seed (1, 0)
    f_val, df_dx = jvp(x, y, 1.0, 0.0)
    numerical_dx = (f_fn(x + eps, y) - f_fn(x, y)) / eps

    # df/dy via JVP with seed (0, 1)
    _, df_dy = jvp(x, y, 0.0, 1.0)
    numerical_dy = (f_fn(x, y + eps) - f_fn(x, y)) / eps

    print("f(%.1f, %.1f) = %.6f" % (x, y, f_val))
    print("df/dx (JVP): analytic=%.6f  numerical=%.6f" % (df_dx, numerical_dx))
    print("df/dy (JVP): analytic=%.6f  numerical=%.6f" % (df_dy, numerical_dy))
    assert abs(df_dx - numerical_dx) < 1e-5
    assert abs(df_dy - numerical_dy) < 1e-5
    print("JVP (push-mode AD) verified.")


if __name__ == "__main__":
    main()
