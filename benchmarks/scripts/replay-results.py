"""Recompute each four-cell table from frozen sequence bitsets (Python 3.6+)."""
import glob
import json
import pathlib
import sys

files = sorted(glob.glob(str(pathlib.Path(sys.argv[1]) / "*.result.json")))
if not files:
    raise SystemExit("no *.result.json files found")
for filename in files:
    result = json.loads(pathlib.Path(filename).read_text())
    if result.get("validity") != "complete":
        raise SystemExit("incomplete result: " + filename)
    sent = result["metrics"]["packetsSent"]
    receiver = result["receiverSnapshot"]["seen"]
    for subscriber in result["subscribers"]:
        counts = [0, 0, 0, 0]
        examples = [[], [], [], []]
        for sequence in range(sent):
            word, bit = divmod(sequence, 64)
            received = bool(receiver[word] & (1 << bit))
            captured = bool(subscriber["seen"][word] & (1 << bit))
            cell = 0 if received and captured else 1 if received else 2 if captured else 3
            counts[cell] += 1
            if len(examples[cell]) < 5:
                examples[cell].append(sequence)
        table = subscriber["evidence"]
        reported = [table[key]["count"] for key in ["both", "receiverOnly", "subscriberOnly", "neither"]]
        reported_examples = [table[key].get("examples", []) for key in ["both", "receiverOnly", "subscriberOnly", "neither"]]
        if counts != reported or examples != reported_examples:
            raise SystemExit("replay mismatch: " + filename)
        print("RAW_REPLAY_PASS run={} subscriber={} cells={}".format(result["runId"], subscriber["index"], counts))
