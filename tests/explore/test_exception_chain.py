from database.connection import get_engine
#from sqlalchemy.orm import Session
#from database.session import get_session

from sqlalchemy import create_engine, text

engine= create_engine( "postgresql://fake_user:fake_password@localhost:5433/fake_database"
)

try:
    with engine.connect() as connection:
        connection.execute(text("SELECT 1"))

except Exception as e:
    print("\nException")
    print("-----------")
    print(type(e))
    print(e)


    cause = e.__cause__
    print("\nCAUSE")
    print("-------")
    print(type(cause))
    print(cause)

    print("\nCAUSE ATTRIBUTES")
    print("------------------")
    print("pgcode:", getattr(cause, "pgcode", None))
    print("pgerror:", getattr(cause, "pgerror", None))

    print("\nCONTEXT")
    print("---------")
    print(type(e.__context__))
    print(e.__context__)




#try:
 #   try:
  #      int("Hello")
   # except ValueError as original_error:
    #    raise RuntimeError("Something went wrong") from original_error
#except Exception as e:
 #   print(type(e))
  #  print(type(e.__cause__))
   # print(type(e.__context__))


#try:
#    with engine.connect() as connection:
#        connection.execute(text("SELECT 1"))

#except Exception as e:
#    print("EXCEPTION")
#    print("---------")
#    print(type(e))
#    print(e)

#    print("\nCAUSE")
#    print("-------")
#    print(type(e.__context__))
#    print(e.__context__)







