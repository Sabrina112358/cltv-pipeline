import sys, os, time, resource
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_equivalence import gen, CURR_M
which, n = sys.argv[1], int(sys.argv[2])
old_df, new_df, sin = gen(7, n, int(sys.argv[3]) if len(sys.argv) > 3 else 275)
base = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
t = time.time()
if which == "old":
    from reference_original import transform_old as f; dg, _ = f(old_df, sin, CURR_M)
else:
    from cltv.transform import transform_chunk as f; dg, _ = f(new_df, sin, CURR_M)
peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
print(f"{which}: {time.time()-t:.1f}s  pico RAM ~{peak/1024:.0f} MB (base dados {base/1024:.0f} MB)  dg={dg.height}")
