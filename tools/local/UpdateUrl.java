import java.sql.*;
public class UpdateUrl {public static void main(String[] a)throws Exception {try(var c=DriverManager.getConnection(a[0],"root","root");var p=c.prepareStatement("UPDATE datasource SET connection_url=? WHERE id=3")){p.setString(1,a[0]);p.executeUpdate();}}}
