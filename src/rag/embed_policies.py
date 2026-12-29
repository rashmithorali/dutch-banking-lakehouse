from pathlib import Path
import psycopg2
from pgvector.psycopg2 import register_vector
from sentence_transformers import SentenceTransformer

DB_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "dbname": "banking_rag",
    "user": "postgres",
    "password": "password",
}


def chunk_markdown(text: str, source: str) -> list[dict]:
    """Split markdown by section headers (## ) for clean semantic chunks."""
    sections = text.split("\n## ")
    chunks = []
    for idx, sec in enumerate(sections):
        content = sec.strip() if idx == 0 else f"## {sec.strip()}"
        if content:
            chunks.append({"source": source, "chunk_id": f"{source}_chunk_{idx}", "content": content})
    return chunks


def embed_and_store(policies_dir: str = "data/policies"):
    model = SentenceTransformer("all-MiniLM-L6-v2")
    conn = psycopg2.connect(**DB_CONFIG)
    with conn.cursor() as cur:
        cur.execute("CREATE EXTENSION IF NOT EXISTS vector;")
        conn.commit()
    register_vector(conn)

    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS policy_embeddings (
                chunk_id TEXT PRIMARY KEY,
                source TEXT,
                content TEXT,
                embedding vector(384)
            );
        """)
        for md_file in Path(policies_dir).glob("*.md"):
            chunks = chunk_markdown(md_file.read_text(encoding="utf-8"), md_file.name)
            embeddings = model.encode([c["content"] for c in chunks])
            for chunk, emb in zip(chunks, embeddings):
                cur.execute(
                    """
                    INSERT INTO policy_embeddings (chunk_id, source, content, embedding)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (chunk_id) DO UPDATE
                    SET content = EXCLUDED.content, embedding = EXCLUDED.embedding;
                    """,
                    (chunk["chunk_id"], chunk["source"], chunk["content"], emb.tolist()),
                )
            print(f"Embedded {len(chunks)} chunks from {md_file.name}")
    conn.commit()
    conn.close()


if __name__ == "__main__":
    embed_and_store()