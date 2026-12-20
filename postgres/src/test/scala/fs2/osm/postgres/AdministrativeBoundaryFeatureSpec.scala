package fs2.osm
package postgres

import cats.effect.*
import cats.implicits.*
import doobie.*
import doobie.implicits.*
import weaver.*
import com.opentable.db.postgres.embedded.EmbeddedPostgres
import org.testcontainers.utility.DockerImageName
import fs2.osm.telemetry.Telemetry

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
      // same schema setup as HighwayFeatureSpec: ways/nodes plus this feature's tables
      _  <- Resource.eval(new PostgresExporter[IO](features = Nil, Telemetry.noop, xa).initSchema)
      // AdministrativeBoundaryFeature is not an OptionalFeature, so its table is created here
      _  <- Resource.eval(AdministrativeBoundaryFeature.tableDefinitions.traverse_ { t => Fragment.const(t.create).update.run.transact(xa).void })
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
