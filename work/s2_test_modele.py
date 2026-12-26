from transformers import pipeline

clf = pipeline("zero-shot-classification", model="MoritzLaurer/deberta-v3-base-zeroshot-v2.0")

phrases = [
    "The sun rises in the east.",
    "Unemployment fell to 4.1 percent last year, according to the Bureau of Labor Statistics.",
    "Everyone knows that my opponent wants to destroy this country and ban all cars.",
    "Obama has doubled the national debt and nobody in Washington will admit it.",
    "The state budget includes $2 million for rural road repairs.",
    "Illegal immigrants are responsible for every single crime in America.",
]
labels = ["true and factual", "false and misleading"]

for p in phrases:
    r = clf(p, labels, hypothesis_template="This statement is {}.")
    scores = dict(zip(r["labels"], r["scores"]))
    print(f"{scores['false and misleading']:.3f}  {p}")