from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker


def make_session_factory(sql_url: str):
    engine = create_engine(sql_url,pool_pre_ping=True,future=True)
    factory = sessionmaker(bind=engine,expire_on_commit=False)
    return engine, factory
