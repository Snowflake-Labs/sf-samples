"""Pure lane math, mirrored by the TEAM_TIMELINE view (for unit tests)."""
def finish_times(latencies, team_size):
    lanes = [0] * team_size; out = []
    for i, ms in enumerate(latencies):
        lanes[i % team_size] += ms; out.append(lanes[i % team_size])
    return out

def ms_to_fraction(latencies, passed, team_size, frac=0.95):
    import math
    ft = finish_times(latencies, team_size)
    need = math.ceil(frac * sum(passed))
    done = 0
    for t, p in sorted(zip(ft, passed)):
        done += p
        if done >= need: return t
    return max(ft) if ft else 0
