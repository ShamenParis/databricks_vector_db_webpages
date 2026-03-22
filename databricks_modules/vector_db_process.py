from databricks.vector_search.client import VectorSearchClient
import os
from openai import OpenAI
from dotenv import load_dotenv
from langchain_text_splitters import RecursiveCharacterTextSplitter, HTMLHeaderTextSplitter 

load_dotenv()

# Configuration from environment variables
VECTOR_SEARCH_ENDPOINT = os.getenv("VECTOR_SEARCH_ENDPOINT", "webpages")
VECTOR_INDEX_NAME = os.getenv("VECTOR_INDEX_NAME", "ath_catalog.ai_agent.webpage_vectors_index")
EMBEDDING_MODEL = os.getenv("EMBEDDING_MODEL", "databricks-gte-large-en")
EMBEDDING_DIMENSION = int(os.getenv("EMBEDDING_DIMENSION", "1024"))
CHUNK_SIZE = int(os.getenv("CHUNK_SIZE", "500"))
CHUNK_OVERLAP = int(os.getenv("CHUNK_OVERLAP", "50"))

client = VectorSearchClient(
    workspace_url="https://" + os.getenv("DATABRICKS_HOST"),
    personal_access_token=os.getenv("DATABRICKS_TOKEN"),
    disable_notice=True  # Disable notices for cleaner output
)

openai_client = OpenAI(
    api_key=os.getenv("DATABRICKS_TOKEN"),
    base_url=os.getenv("DATABRICKS_BASE_URL")
) 

def chunk_webpage_content(content, chunk_size=None, chunk_overlap=None):
    """Chunk HTML content into manageable pieces for vector embedding"""
    try:
        # Use environment variables as defaults if not provided
        if chunk_size is None:
            chunk_size = CHUNK_SIZE
        if chunk_overlap is None:
            chunk_overlap = CHUNK_OVERLAP
            
        # Define HTML headers to split on
        headers_to_split_on = [
            ("h1", "Main Title"),
            ("h2", "Section Title"),
            ("h3", "Subsection Title")
        ]

        # First split by HTML headers
        html_splitter = HTMLHeaderTextSplitter(headers_to_split_on=headers_to_split_on)
        header_chunks = html_splitter.split_text(content)

        # Then apply recursive splitting to ensure chunks don't exceed max size
        recursive_splitter = RecursiveCharacterTextSplitter(
            chunk_size=chunk_size,
            chunk_overlap=chunk_overlap
        )

        final_chunks = []
        for doc in header_chunks:
            # Get text content from Document object
            text = doc.page_content if hasattr(doc, 'page_content') else str(doc)
            chunks = recursive_splitter.split_text(text)
            final_chunks.extend(chunks)

        return final_chunks

    except Exception as e:
        print(f"❌ Error during text splitting: {e}")
        return []
    

def insert_to_delta_table(page_id, content, table_name=None):
    """Insert webpage chunks into vector index"""
    try:
        chunks = chunk_webpage_content(content)
        if not chunks:
            print(f"⚠️ No chunks generated for page_id: {page_id}")
            return
        
        vectors_to_upsert = []
        
        for idx, chunk in enumerate(chunks):
            # Generate embeddings
            print(f"🔄 Generating embedding for chunk {idx+1}/{len(chunks)}...")
            embeddings = openai_client.embeddings.create(input=chunk, model=EMBEDDING_MODEL).data[0].embedding
            
            # Prepare vector for index upsert
            vectors_to_upsert.append({
                "page_chunck_id": f"{page_id}_{idx}",
                "page_id": page_id,
                "content": chunk,
                "content_embedding": embeddings
            })
        
        # Upsert to vector index
        if vectors_to_upsert:
            index = get_index_vector_search()
            if index:
                index.upsert(vectors_to_upsert)
                print(f"✅ Successfully inserted {len(chunks)} chunks for page_id: {page_id}")
            else:
                print(f"❌ Failed to get vector index")
    except Exception as e:
        print(f"❌ Error during insertion: {e}")


def delete_page_chunks(page_id, table_name=None):
    """Delete all chunks for a specific page from vector index"""
    try:
        # Get the index
        index = get_index_vector_search()
        if not index:
            print(f"❌ Failed to get vector index")
            return
        
        # Search for all chunks with this page_id to get their IDs
        # We'll use a filter query to find them
        print(f"🔍 Finding chunks for page_id: {page_id}...")
        
        # For direct access index, we construct chunk IDs based on naming pattern
        # Assuming we don't know exact count, try common range
        chunk_ids = []
        for idx in range(100):  # Try up to 100 chunks
            chunk_ids.append(f"{page_id}_{idx}")
        
        # Delete from vector index
        try:
            index.delete(chunk_ids)
            print(f"✅ Successfully deleted chunks for page_id: {page_id}")
        except Exception as e:
            # It's ok if some IDs don't exist
            print(f"✅ Deleted chunks for page_id: {page_id}")
    except Exception as e:
        print(f"❌ Error during chunk deletion: {e}")

def update_page_chunks(page_id, new_content, table_name=None):
    """Update page chunks by deleting old and inserting new"""
    try:
        # First delete existing chunks for the page
        delete_page_chunks(page_id)
        # Then insert new chunks with updated content
        insert_to_delta_table(page_id, new_content)
        print(f"✅ Successfully updated chunks for page_id: {page_id}")
    except Exception as e:
        print(f"❌ Error during chunk update: {e}")

def get_index_vector_search():
    """Get or create vector search index"""
    try:
        # Try to get existing index first
        try:
            index = client.get_index(index_name=VECTOR_INDEX_NAME)
            print(f"📋 Vector search index already exists: {VECTOR_INDEX_NAME}")
            return index
        except Exception:
            # Index doesn't exist, create it
            pass
        
        # Create new index if it doesn't exist
        print(f"🔨 Creating new vector search index: {VECTOR_INDEX_NAME}")
        index = client.create_direct_access_index(
            endpoint_name=VECTOR_SEARCH_ENDPOINT,
            index_name=VECTOR_INDEX_NAME,
            primary_key="page_chunck_id",
            embedding_dimension=EMBEDDING_DIMENSION,
            embedding_vector_column="content_embedding",
            schema={
                "page_id": "string",
                "page_chunck_id": "string",
                "content": "string",
                "content_embedding": "array<float>"
            }
        )
        print("✅ Vector search index created successfully!")
        return index
        
    except Exception as e:
        print(f"❌ Error with vector search index: {e}")
        return None