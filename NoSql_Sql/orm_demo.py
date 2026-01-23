from sqlalchemy import create_engine, Column, Integer, String, ForeignKey
from sqlalchemy.orm import  sessionmaker, relationship, declarative_base

# 1. Konfiguracja połączenia (korzystamy z tego samego kontenera MySQL co wcześniej)
# Format: dialect+driver://username:password@host:port/database
DATABASE_URL = "mysql+mysqlconnector://root:password@localhost:3306/nosql_demo"

engine = create_engine(DATABASE_URL, echo=False) # echo=True pokazałoby wygenerowany SQL w konsoli
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()

# --- 2. Definicja Modelu (Klasy zamiast CREATE TABLE) ---
# To jest odpowiednik @Entity w Javie/JPA

class User(Base):
    __tablename__ = "users_orm" # Nowa nazwa tabeli, żeby nie gryzła się z poprzednim demo

    id = Column(Integer, primary_key=True, index=True)
    name = Column(String(255))
    email = Column(String(255))

    # Magia ORM: Relacja. 
    # SQLAlchemy sam "dociągnie" tagi powiązane z tym użytkownikiem.
    tags = relationship("Tag", back_populates="owner", cascade="all, delete-orphan")

    def __repr__(self):
        return f"<User(name={self.name})>"

class Tag(Base):
    __tablename__ = "tags_orm"

    id = Column(Integer, primary_key=True, index=True)
    tag_name = Column(String(50))
    user_id = Column(Integer, ForeignKey("users_orm.id"))

    owner = relationship("User", back_populates="tags")

    def __repr__(self):
        return f"<Tag({self.tag_name})>"


# --- 3. Scenariusz Demonstracyjny ---
def run_orm_demo():
    print("\n" + "="*50)
    print(" DEMO: MySQL + ORM (SQLAlchemy)")
    print("="*50)

    # KROK A: Tworzenie schematu (DDL)
    # W ORM nie piszemy "CREATE TABLE". Mówimy "stwórz strukturę na podstawie klas".
    print("[Krok 1] Generowanie tabel na podstawie klas Pythona...")
    Base.metadata.drop_all(bind=engine) # Czyścimy stare
    Base.metadata.create_all(bind=engine)
    
    session = SessionLocal()
    
    try:
        # KROK B: Wstawianie danych (Insert)
        # Pracujemy na obiektach, nie myślimy o kluczach obcych (FK).
        print("[Krok 2] Zapis: Tworzymy obiekty i relacje w pamięci...")
        
        new_user = User(name="Piotr Developer", email="piotr@orm.com")
        
        # Dodajemy tagi bezpośrednio do listy w obiekcie użytkownika!
        # ORM sam zadba o wstawienie odpowiednich ID do tabeli 'tags_orm'.
        new_user.tags = [
            Tag(tag_name="python"),
            Tag(tag_name="sqlalchemy"),
            Tag(tag_name="orm_magic")
        ]

        session.add(new_user)
        session.commit() # Tu następuje fizyczny INSERT do obu tabel
        print("   -> Obiekt zapisany (SQLAlchemy wykonało INSERTy pod spodem).")

        # KROK C: Odczyt danych (Select)
        print("[Krok 3] Odczyt: Pobieranie obiektu i jego zależności...")
        
        # Pobieramy użytkownika
        # Nie piszemy JOIN. Po prostu pobieramy obiekt.
        user_from_db = session.query(User).filter(User.name == "Piotr Developer").first()
        
        print(f"   -> Pobrany User: {user_from_db.name}")
        
        # Dostęp do tagów. W tym momencie (zależnie od konfiguracji) 
        # ORM wykonuje drugie zapytanie lub JOIN w tle.
        print(f"   -> Jego tagi (automatycznie pobrane): {user_from_db.tags}")

    except Exception as e:
        print(f"Błąd: {e}")
    finally:
        session.close()

if __name__ == "__main__":
    run_orm_demo()