import threading

from sqlalchemy import create_engine
from sqlalchemy.orm import declarative_base, sessionmaker

from .settings import settings
from ..utils.logger import setup_logger


logger = setup_logger(__name__)

class DatabaseManager:
    """
    Thread-Safe Singleton Class to manage the database connection pool.
    Ensures only one instance of the database engine is created, 
    even under heavy concurrent traffic (Race Conditions).
    """
    _instance = None
    _lock = threading.Lock()  # 1. Create a class-level lock

    def __new__(cls):
        # 2. First check (without lock) for performance
        if cls._instance is None:
            # 3. Acquire the lock before creating the instance
            with cls._lock:
                # 4. Double-check (inside the lock) to ensure another thread 
                # didn't already create it while this thread was waiting
                if cls._instance is None:
                    logger.info("Initializing Thread-Safe Singleton DatabaseManager...")
                    cls._instance = super(DatabaseManager, cls).__new__(cls)
                    cls._instance._initialize()
        return cls._instance

    def _initialize(self):
        """
        Private method to set up the engine and session factory.
        """
        self.DATABASE_URL = settings.DATABASE_URL
        
        # Create the connection pool (Engine)
        self.engine = create_engine(self.DATABASE_URL, 
                                    echo=False
                                    )
        
        # Create the session factory
        self.SessionLocal = sessionmaker(autocommit=False, 
                                         autoflush=False, 
                                         bind=self.engine
                                         )
        
        # Base class for models
        self.Base = declarative_base()

# Instantiate the Singleton safely
db_manager = DatabaseManager()

# Export variables
engine = db_manager.engine
Base = db_manager.Base
SessionLocal = db_manager.SessionLocal

def get_db():
    """
    Dependency generator for FastAPI to create and close database sessions safely.
    """
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()
        