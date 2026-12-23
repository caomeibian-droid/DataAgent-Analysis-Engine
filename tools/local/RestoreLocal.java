import java.sql.*;import java.nio.file.*;
public class RestoreLocal {public static void main(String[] a)throws Exception{
 String url="jdbc:h2:file:./.local-runtime/dataagent;DATABASE_TO_LOWER=true;MODE=MySQL;DB_CLOSE_ON_EXIT=FALSE";
 try(var c=DriverManager.getConnection(url,"root","root")){
 try(var r=Files.newBufferedReader(Path.of(".local-runtime/snapshot.sql"))){org.h2.tools.RunScript.execute(c,r);}
 try(var p=c.prepareStatement("UPDATE datasource SET connection_url=? WHERE id=3")){p.setString(1,url);p.executeUpdate();}
 try(var s=c.createStatement();var r=s.executeQuery("SELECT COUNT(*) FROM product_db.orders")){r.next();System.out.println("orders="+r.getInt(1));}
 try(var s=c.createStatement();var r=s.executeQuery("SELECT COUNT(*) FROM model_config")){r.next();System.out.println("models="+r.getInt(1));}
 }
}}
