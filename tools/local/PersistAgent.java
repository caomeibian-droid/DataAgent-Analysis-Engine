import java.lang.instrument.Instrumentation;
import java.sql.*;
import java.nio.file.*;
public class PersistAgent {
 public static void agentmain(String arg, Instrumentation inst) throws Exception {
  for(Class<?> cls:inst.getAllLoadedClasses()) if(cls.getName().equals("org.h2.Driver")) {
   Driver d=(Driver)cls.getDeclaredConstructor().newInstance();
   java.util.Properties p=new java.util.Properties();p.setProperty("user","root");p.setProperty("password","root");
   try(Connection c=d.connect("jdbc:h2:mem:nl2sql_database;DB_CLOSE_DELAY=-1;DATABASE_TO_LOWER=true;MODE=MySQL;DB_CLOSE_ON_EXIT=FALSE",p);Statement s=c.createStatement()) {
    s.execute("SCRIPT TO '"+arg.replace("'","''")+"'");
   }
   return;
  }
  throw new IllegalStateException("H2 driver not loaded");
 }
}
