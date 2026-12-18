package fs2.osm
package postgres

import cats.effect.*
import cats.implicits.*
import doobie.*
import doobie.implicits.*
import weaver.*
import com.opentable.db.postgres.embedded.EmbeddedPostgres
import org.testcontainers.utility.DockerImageName

object AdministrativeBoundaryFeatureSpec extends IOSuite {
  import AdministrativeBoundaryFeature.*
  import Schema.*

  override type Res = Transactor[IO]
  override def sharedResource: Resource[IO, Res] = {
    // embedded PostGIS per suite, same as HighwayFeatureSpec; no local DB needed
    val conn = Resource.make(IO(EmbeddedPostgres
      .builder()
      .setImage(DockerImageName.parse("postgis/postgis"))
      .start()
      .getPostgresDatabase()
      .getConnection()))(c => IO(c.close()))
    for
      c  <- conn
      xa  = Transactor.fromConnection[IO](c, logHandler = Option.empty)
      _  <- Resource.eval(Fragment.const(tableDefinitions.head.drop).update.run.transact(xa))
      _  <- Resource.eval(Fragment.const(tableDefinitions.head.create).update.run.transact(xa))
    yield xa
  }

  // test("simple waters from ways") { xa =>
  //   val actual = dataGenerator
  //     .map { (key, operation) => operation.transact(xa).map { key -> _ } }
  //     .sequence

  //   for
  //     summary <- actual
  //   yield expect(summary == List("waters" -> 2409))
  // }


  // test("insert") { xa =>
  //   val insertions = insert[IO](xa).foldMonoid.compile.lastOrError
  //   for
  //     count <- insertions
  //   yield expect.all(count == 201)
  // }
}
