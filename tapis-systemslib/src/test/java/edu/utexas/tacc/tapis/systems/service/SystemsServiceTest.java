package edu.utexas.tacc.tapis.systems.service;

import com.google.gson.JsonObject;
import edu.utexas.tacc.tapis.client.shared.exceptions.TapisClientException;
import edu.utexas.tacc.tapis.shared.exceptions.TapisException;
import edu.utexas.tacc.tapis.shared.security.ServiceClients;
import edu.utexas.tacc.tapis.shared.security.ServiceContext;
import edu.utexas.tacc.tapis.shared.security.TenantManager;
import edu.utexas.tacc.tapis.shared.threadlocal.TapisThreadContext;
import edu.utexas.tacc.tapis.shared.utils.TapisGsonUtils;
import edu.utexas.tacc.tapis.shared.utils.TapisUtils;
import edu.utexas.tacc.tapis.sharedapi.security.AuthenticatedUser;
import edu.utexas.tacc.tapis.sharedapi.security.ResourceRequestUser;
import edu.utexas.tacc.tapis.systems.IntegrationUtils;
import edu.utexas.tacc.tapis.systems.IntegrationUtils.TmsGetPubKeyRequest;
import edu.utexas.tacc.tapis.systems.config.RuntimeParameters;
import edu.utexas.tacc.tapis.systems.dao.SystemsDao;
import edu.utexas.tacc.tapis.systems.dao.SystemsDaoImpl;
import edu.utexas.tacc.tapis.systems.model.*;

import okhttp3.*;
import org.apache.commons.lang3.StringUtils;
import org.glassfish.hk2.api.ServiceLocator;
import org.glassfish.hk2.utilities.ServiceLocatorUtilities;
import org.glassfish.hk2.utilities.binding.AbstractBinder;
import org.testng.Assert;
import org.testng.annotations.AfterSuite;
import org.testng.annotations.BeforeSuite;
import org.testng.annotations.Test;

import edu.utexas.tacc.tapis.systems.model.TSystem.AuthnMethod;
import edu.utexas.tacc.tapis.systems.model.TSystem.Permission;
import edu.utexas.tacc.tapis.systems.model.TSystem.SystemOperation;

import javax.ws.rs.BadRequestException;
import javax.ws.rs.ForbiddenException;
import javax.ws.rs.NotFoundException;
import java.io.*;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static edu.utexas.tacc.tapis.systems.IntegrationUtils.*;
import static edu.utexas.tacc.tapis.systems.service.CredUtils.*;
import static org.testng.Assert.assertNotNull;
import static edu.utexas.tacc.tapis.systems.model.Credential.SECRETS_MASK;

/**
 * Test the SystemsService implementation class against a DB running locally
 * Note that this test has the following dependencies running locally or in dev
 *    Database - typically local
 *    Tenants service - typically dev
 *    Tokens service - typically dev and obtained from tenants service
 *    Security Kernel service - typically dev and obtained from tenants service
 *
 * TMS test settings for DEV
 *   TMS_URL= https://tms-server-dev.tacc.utexas.edu:3000
 *   TMS_CLIENT_ID= tapis
 *   TMS_CLIENT_KEY= *************
 *   TMS_TEST_HOST=129.114.35.161
 *   TMS_TEST_USER=testuser9
 *   TMS_ADMIN_ID= "~~admin"
 *   TMS_ADMIN_KEY= "*****"
 */
@Test(groups={"integration"})
public class SystemsServiceTest
{
  // Http client used to call TMS server
  private static final OkHttpClient httpClient = new OkHttpClient();

  private SystemsService svc;
  private SystemsServiceImpl svcImpl;
  private CredUtils credUtils;
  private SchedulerProfileServiceImpl svcSchedProfile;
  private CredentialsServiceImpl svcCred;
  private SystemsDaoImpl dao;
  private ResourceRequestUser rOwner1, rOwner3, rOwner4, rOwner5, rOwner6,
          rTestUser0, rTestUser1, rTestUser2, rTestUser3, rTestUser4, rTestUser5,
          rParentChild1, rParentChild2, rParentChild3,
          rAdminUser, rAppsSvcTestUser1, rFilesSvcAsFiles,
          rFilesSvcOwner1, rFilesSvcTestUser3, rFilesSvcTestUser4, rFilesSvcTestUser5,
          rJobsSvcOwner1, rAppsSvcOwner1, rRestrictedSvc;

  // Create test system definitions and scheduler profiles in memory
  static final String testKey = "Svc";
  static final int numSystems = 42; // UNUSED SYSTEMS: None
  static final int numSchedulerProfiles = 7;
  static final TSystem dtnSystem1 = IntegrationUtils.makeDtnSystem1(testKey);
  static final TSystem dtnSystem2 = IntegrationUtils.makeDtnSystem2(testKey);
  static final TSystem s3System1 = IntegrationUtils.makeS3System(testKey+"1"); // Used in testCredCheckS3
  static final TSystem s3System2 = IntegrationUtils.makeS3System(testKey+"2"); // Used in testCreateInvalidHostEvalRootDir
  static final TSystem[] systems = IntegrationUtils.makeSystems(numSystems, testKey);

  // Get various usernames and credentials from environment
  static final String testTapisLoginUserMapping = System.getenv(TAPIS_TEST_USERNAME_ENV_VAR);
  static final String testTapisUserP = System.getenv(TAPIS_TEST_PASSWORD_ENV_VAR);
  static final String loginUserS3 = TAPIS_TEST_S3_HOST_LOGIN_USER;
  static final String testS3Key = System.getenv(TAPIS_TEST_S3_KEY_ENV_VAR);
  static final String testS3Secret = System.getenv(TAPIS_TEST_S3_SECRET_ENV_VAR);

  // Create most Credential and ReqCreateCredential objects here. Some are shared.
  // ReqCreateCredentials
  static final ReqCreateCredential reqCreateCredGoodPasswd = new ReqCreateCredential(testTapisUserP, null, null,
          null, null, null, null, null, testTapisLoginUserMapping,
          null, null);
  static final ReqCreateCredential reqCreateCredFakeNoLoginUser = new ReqCreateCredential("fakePassword1", "fakePrivateKey1", "fakePublicKey1",
          "fakeAccessKey1", "fakeAccessSecret1", "fakeAccessToken1", "fakeRefreshToken1", "fakeCert1",
          null, null, null);
  static final ReqCreateCredential reqCredFake = new ReqCreateCredential("fakePassword", null, null,
          null, null, null, null, null, testTapisLoginUserMapping,
          null, null);
  static final ReqCreateCredential reqCredGoodWithLoginMapping = new ReqCreateCredential(testTapisUserP, null, null,
          null, null, null, null, null, testTapisLoginUserMapping,
          null, null);
  static final ReqCreateCredential reqCreateCredGoodS3 = new ReqCreateCredential(null, null, null,
          testS3Key, testS3Secret, null, null, null, loginUserS3,
          null, null);
  static final ReqCreateCredential reqCreateCredFakeS3 = new ReqCreateCredential(null, null, null,
          "fakeAccessKey", "fakeAccessSecret", null, null, null, loginUserS3,
          null, null);

  // Special cases for testUserCredentials
  // cred3NoLoginUser - all creds except TMS
  static final ReqCreateCredential reqCreateCred3NoLoginUser = new ReqCreateCredential("fakePassword3", "fakePrivateKey3", "fakePublicKey3",
          "fakeAccessKey3", "fakeAccessSecret3", "fakeAccessToken", "fakeRefreshToken", "fakeCert3",
          null, null, null);
  static final ReqCreateCredential reqCreateCred3NoLoginUserAccessAuthn = new ReqCreateCredential(null, null, null,
          "fakeAccessKey3a", "fakeAccessSecret3a", null, null, null, null,
          null, null);
  static final ReqCreateCredential reqCreateCred4LoginUser = new ReqCreateCredential("fakePassword4", null, null,
          null, null, null, null, null, testUser4LinuxUser,
          null, null);
  static final ReqCreateCredential cred5A_NoLoginUser = new ReqCreateCredential("fakePassword5a", null, null,
          null, null, null, null, null, null,
          null, null);
  static final ReqCreateCredential cred5NoLoginLinuxUser = new ReqCreateCredential("fakePassword5LinuxUser", null, null,
          null, null, null, null, null, null,
          null, null);
  static final ReqCreateCredential cred5B_LoginUser = new ReqCreateCredential("fakePassword5b", null, null,
          null, null, null, null, null, testUser5LinuxUser,
          null, null);

  // Credentials
  static final Credential credInvalidPrivateSshKey =
          new Credential(null, null, null, invalidPrivateSshKey, invalidPublicSshKey, null, null, null, null, null, null, null, null, null, null);
  static final Credential credNoLoginUser =
          new Credential(null, null, "fakePassword", null, null, null, null, null, null, null, null, null, null, null, null);

  static final Credential fakeCred = new Credential(AuthnMethod.PASSWORD, "fakeLoginUser", "fakePassword", "fakePrivateKey", "fakePublicKey",
          "fakeAccessKey", "fakeAccessSecret", "fakeAccessToken", "fakeRefreshToken", "fakeCert",
          "fakeTmsPrivateKey", "fakeTmsPublicKey", "fakeTmsFingerprint", "fakeRP", "fakeRPAccount");
  static final Credential fakeCredNoLoginUserMapping = new Credential(AuthnMethod.PASSWORD, null, "fakePassword", "fakePrivateKey", "fakePublicKey",
                       "fakeAccessKey", "fakeAccessSecret", "fakeAccessToken", "fakeRefreshToken", "fakeCert",
                       "fakeTmsPrivateKey", "fakeTmsPublicKey", "fakeTmsFingerprint", "fakeRP", "fakeRPAccount");
  static final Credential credGoodPasswd = new Credential(AuthnMethod.PASSWORD, null, testTapisUserP, null, null, null, null, null, null, null, null, null, null, null, null);
  static final Credential credGoodS3 = new Credential(AuthnMethod.ACCESS_KEY, loginUserS3, null, null, null, testS3Key, testS3Secret, null, null, null, null, null, null, null, null);

  List<TSystem> parentSystems = new ArrayList<>();
  SchedulerProfile[] schedulerProfiles = IntegrationUtils.makeSchedulerProfiles(numSchedulerProfiles, testKey);

  @BeforeSuite
  public void setUp() throws Exception
  {
    System.out.println("Executing BeforeSuite setup method: " + SystemsServiceTest.class.getSimpleName());
    // Setup for HK2 dependency injection
    ServiceLocator locator = ServiceLocatorUtilities.createAndPopulateServiceLocator();
    ServiceLocatorUtilities.bind(locator, new AbstractBinder() {
      @Override
      protected void configure() {
        bind(SystemsServiceImpl.class).to(SystemsService.class);
        bind(CredentialsServiceImpl.class).to(CredentialsServiceImpl.class);
        bind(SchedulerProfileServiceImpl.class).to(SchedulerProfileServiceImpl.class);
        bind(SystemsServiceImpl.class).to(SystemsServiceImpl.class);
        bind(SystemsDaoImpl.class).to(SystemsDao.class);
        bind(SysUtils.class).to(SysUtils.class);
        bind(AuthUtils.class).to(AuthUtils.class);
        bind(CredUtils.class).to(CredUtils.class);
        bindFactory(ServiceContextFactory.class).to(ServiceContext.class);
        bindFactory(ServiceClientsFactory.class).to(ServiceClients.class);
      }
    });
    locator.inject(this);

    // Initialize TenantManager and services
    String url = RuntimeParameters.getInstance().getTenantsSvcURL();
    TenantManager.getInstance(url).getTenants();

    // Initialize services
    svc = locator.getService(SystemsService.class);
    svcImpl = locator.getService(SystemsServiceImpl.class);
    svcSchedProfile = locator.getService(SchedulerProfileServiceImpl.class);
    svcCred = locator.getService(CredentialsServiceImpl.class);
    dao = new SystemsDaoImpl();
    svcImpl.initService(siteId, adminTenantName, RuntimeParameters.getInstance());
    CredUtils.initTmsConfiguration();
    credUtils = locator.getService(CredUtils.class);

    // Initialize users and service
    rAdminUser = new ResourceRequestUser(new AuthenticatedUser(adminUser, tenantName, TapisThreadContext.AccountType.user.name(),
                                                               null, adminUser, tenantName, null, null, null));
    rOwner1 = new ResourceRequestUser(new AuthenticatedUser(owner1, tenantName, TapisThreadContext.AccountType.user.name(),
                                                            null, owner1, tenantName, null, null, null));
    rOwner3 = new ResourceRequestUser(new AuthenticatedUser(owner3, tenantName, TapisThreadContext.AccountType.user.name(),
                                                            null, owner3, tenantName, null, null, null));
    rOwner4 = new ResourceRequestUser(new AuthenticatedUser(owner4, tenantName, TapisThreadContext.AccountType.user.name(),
                                                            null, owner4, tenantName, null, null, null));
    rOwner5 = new ResourceRequestUser(new AuthenticatedUser(owner5, tenantName, TapisThreadContext.AccountType.user.name(),
                                                            null, owner5, tenantName, null, null, null));
    rOwner6 = new ResourceRequestUser(new AuthenticatedUser(owner6, tenantName, TapisThreadContext.AccountType.user.name(),
                                                            null, owner6, tenantName, null, null, null));
    rTestUser0 = new ResourceRequestUser(new AuthenticatedUser(testUser0, tenantName, TapisThreadContext.AccountType.user.name(),
                                                   null, testUser0, tenantName, null, null, null));
    rTestUser1 = new ResourceRequestUser(new AuthenticatedUser(testUser1, tenantName, TapisThreadContext.AccountType.user.name(),
                                                   null, testUser1, tenantName, null, null, null));
    rTestUser2 = new ResourceRequestUser(new AuthenticatedUser(testUser2, tenantName, TapisThreadContext.AccountType.user.name(),
                                                   null, testUser2, tenantName, null, null, null));
    rTestUser3 = new ResourceRequestUser(new AuthenticatedUser(testUser3, tenantName, TapisThreadContext.AccountType.user.name(),
                                                   null, testUser3, tenantName, null, null, null));
    rTestUser4 = new ResourceRequestUser(new AuthenticatedUser(testUser4, tenantName, TapisThreadContext.AccountType.user.name(),
                                                   null, testUser4, tenantName, null, null, null));
    rTestUser5 = new ResourceRequestUser(new AuthenticatedUser(testUser5, tenantName, TapisThreadContext.AccountType.user.name(),
                                                   null, testUser5, tenantName, null, null, null));
    rParentChild1 = new ResourceRequestUser(new AuthenticatedUser(parentChild1, tenantName, TapisThreadContext.AccountType.user.name(),
                                                   null, parentChild1, tenantName, null, null, null));
    rParentChild2 = new ResourceRequestUser(new AuthenticatedUser(parentChild2, tenantName, TapisThreadContext.AccountType.user.name(),
                                                   null, parentChild2, tenantName, null, null, null));
    rParentChild3 = new ResourceRequestUser(new AuthenticatedUser(parentChild3, tenantName, TapisThreadContext.AccountType.user.name(),
                                                   null, parentChild3, tenantName, null, null, null));
    rFilesSvcAsFiles = new ResourceRequestUser(new AuthenticatedUser(filesSvcName, adminTenantName, TapisThreadContext.AccountType.service.name(),
                                                    null, filesSvcName, adminTenantName, null, null, null));
    rFilesSvcOwner1 = new ResourceRequestUser(new AuthenticatedUser(filesSvcName, adminTenantName, TapisThreadContext.AccountType.service.name(),
                                                   null, owner1, tenantName, null, null, null));
    rFilesSvcTestUser3 = new ResourceRequestUser(new AuthenticatedUser(filesSvcName, adminTenantName, TapisThreadContext.AccountType.service.name(),
                                                   null, testUser3, tenantName, null, null, null));
    rFilesSvcTestUser4 = new ResourceRequestUser(new AuthenticatedUser(filesSvcName, adminTenantName, TapisThreadContext.AccountType.service.name(),
                                                   null, testUser4, tenantName, null, null, null));
    rFilesSvcTestUser5 = new ResourceRequestUser(new AuthenticatedUser(filesSvcName, adminTenantName, TapisThreadContext.AccountType.service.name(),
                                                   null, testUser5, tenantName, null, null, null));
    rJobsSvcOwner1 = new ResourceRequestUser(new AuthenticatedUser(jobsSvcName, adminTenantName, TapisThreadContext.AccountType.service.name(),
                                             null, owner1, tenantName, null, null, null));
    rAppsSvcOwner1 = new ResourceRequestUser(new AuthenticatedUser(appsSvcName, adminTenantName, TapisThreadContext.AccountType.service.name(),
                                             null, owner1, tenantName, null, null, null));
    rAppsSvcTestUser1 = new ResourceRequestUser(new AuthenticatedUser(appsSvcName, adminTenantName, TapisThreadContext.AccountType.service.name(),
                                                null, testUser1, tenantName, null, null, null));
    rRestrictedSvc = new ResourceRequestUser(new AuthenticatedUser(restrictedSvcName, adminTenantName, TapisThreadContext.AccountType.service.name(),
                                             null, testUser1, tenantName, null, null, null));

    // Cleanup anything leftover from previous failed run
    tearDown();

    // Create DTN systems for other systems to reference. Otherwise, some system definitions are not valid.
    svc.createSystem(rOwner1, dtnSystem1, skipCredCheckTrue, rawDataEmptyJson);
    svc.createSystem(rOwner1, dtnSystem2, skipCredCheckTrue, rawDataEmptyJson);

    // Create a scheduler profile for systems to reference
    System.out.println("Creating scheduler profile with name: " + batchSchedulerProfile1);
    List<SchedulerProfile.HiddenOption> hiddenOptions = Arrays.asList(SchedulerProfile.HiddenOption.MEM);
    String moduleLoadCmd = "modload1";
    String[] modulesToLoad = {"value1"};
    List<ModuleLoadSpec> moduleLoads = List.of(new ModuleLoadSpec(moduleLoadCmd, modulesToLoad));
    SchedulerProfile sp = new SchedulerProfile(tenantName, batchSchedulerProfile1, "test profile1",  owner1,
                                               moduleLoads, hiddenOptions, null, null, null);
    svcSchedProfile.createSchedulerProfile(rOwner1, sp);
    System.out.println("Creating scheduler profile with name: " + batchSchedulerProfile2);
    sp = new SchedulerProfile(tenantName, batchSchedulerProfile2, "test profile2",  owner1, moduleLoads, hiddenOptions,
                              null, null, null);
    svcSchedProfile.createSchedulerProfile(rOwner1, sp);

  }

  @AfterSuite
  public void tearDown() throws Exception
  {
    System.out.println("Executing AfterSuite teardown for " + SystemsServiceTest.class.getSimpleName());
    // Remove non-owner permissions granted during the tests
    try { svc.revokeUserPermissions(rOwner1, systems[9].getId(), testUser3, testPermsREADMODIFY, rawDataEmptyJson); }
    catch (Exception e) { }
    try { svc.revokeUserPermissions(rOwner1, systems[12].getId(), testUser3, testPermsREADMODIFY, rawDataEmptyJson); }
    catch (Exception e) { }
    try { svc.revokeUserPermissions(rOwner1, systems[12].getId(), testUser2, testPermsREADMODIFY, rawDataEmptyJson); }
    catch (Exception e) { }
    try { svc.revokeUserPermissions(rOwner1, systems[14].getId(), testUser3, testPermsREADMODIFY, rawDataEmptyJson); }
    catch (Exception e) { }
    try { svc.revokeUserPermissions(rOwner1, systems[14].getId(), testUser2, testPermsREADMODIFY, rawDataEmptyJson); }
    catch (Exception e) { }

    // Remove all objects created by tests
    for (int i = 0; i < numSystems; i++)
    {
      svcImpl.hardDeleteSystem(rAdminUser, tenantName, systems[i].getId());
    }

    // if this assertion fails, it means that tests have been added that create more parent systems.  We need to
    // know what the max number is so that when this method is called at the beginning of the test, we know how many
    // parent/child systems to look for to clean up.  At the end of the tests we always know which ones to clean up.
    // Just make MAX_PARENT_SYSTEMS larger - it's not a "real" error.
    // used for cleanup
    int MAX_PARENT_SYSTEMS = 13;
    Assert.assertTrue(parentSystems.size() <= MAX_PARENT_SYSTEMS);
    List<String> parentIds = new ArrayList<>();
    if(parentSystems.size() == 0) {
      for(int i = 0; i < MAX_PARENT_SYSTEMS; i++) {
        parentIds.add(getParentSysName(i));
      }
    } else {
      for(TSystem parentSystem : parentSystems) {
        parentIds.add(parentSystem.getId());
      }
    }

    // Delete all child systems.
    for(String childUser : childUsers)
    {
      List<TSystem> childSystems = dao.getSystems(rAdminUser, childUser, null, null, -1, null,
                                             0, null, true, listTypeOwned, null, null);
      for(TSystem cSystem : childSystems)
      {
        svcImpl.hardDeleteSystem(rAdminUser, tenantName, cSystem.getId());
      }
    }

    // Delete all parent systems.
    for(String pSystemId : parentIds) { svcImpl.hardDeleteSystem(rAdminUser, tenantName, pSystemId); }

    svcImpl.hardDeleteSystem(rAdminUser, tenantName, s3System1.getId());
    svcImpl.hardDeleteSystem(rAdminUser, tenantName, s3System2.getId());
    svcImpl.hardDeleteSystem(rAdminUser, tenantName, dtnSystem2.getId());
    svcImpl.hardDeleteSystem(rAdminUser, tenantName, dtnSystem1.getId());

    for (int i = 0; i < numSchedulerProfiles+1; i++)
    {
      svcSchedProfile.deleteSchedulerProfile(rTestUser2, schedulerProfiles[i].getName());
    }
    svcSchedProfile.deleteSchedulerProfile(rOwner1, batchSchedulerProfile1);
    svcSchedProfile.deleteSchedulerProfile(rOwner1, batchSchedulerProfile2);

    Assert.assertFalse(svc.checkForSystem(rAdminUser, systems[0].getId()),
            "System not deleted. System name: " + systems[0].getId());
    Assert.assertFalse(svcSchedProfile.checkForSchedulerProfile(rAdminUser, schedulerProfiles[0].getName()),
            "SchedulerProfile not deleted. Profile name: " + schedulerProfiles[0].getName());
  }

  @Test
  public void testCreateSystem() throws Exception
  {
    TSystem sys0 = systems[0];
    String sysId = sys0.getId();
    svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson);
    TSystem tmpSys = svc.getSystem(rOwner1, sysId, null, false, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    Assert.assertNotNull(tmpSys, "Failed to create item: " + sysId);
    System.out.println("Found item: " + sysId);
    boolean isStaticEffUser = !tmpSys.isDynamicEffectiveUser();
    // Validate that a credInfo record has been created.
    CredentialInfo ci = dao.getCredInfo(tenantName, sys0.getId(), sys0.getOwner(), isStaticEffUser);
    Assert.assertNotNull(ci, "No CredInfo created");
    // Check value of hasCredentials
    Assert.assertFalse(ci.hasCredentials(), "hasCredentials should be false");
  }

  // Create a system using minimal attributes:
  //   id, systemType, host, defaultAuthnMethod, canExec
  @Test
  public void testCreateSystemMinimal() throws Exception
  {
    TSystem sys0 = makeMinimalSystem(systems[11], null);
    svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson);
  }

  // Test credential verification for linux
  // Also, to avoid having to create another system and duplicate a lot of code,
  //  test hostEval endpoint functionality here.
  @Test
  public void testCredCheckLinux() throws Exception
  {
    TSystem sys0 = systems[34];
    String targetUser = owner1;
    String sysId = sys0.getId();
    // Get username and password from environment
    // Use username from env for both login mapping and static effUser
    String staticEffUser = testTapisLoginUserMapping;
    if (StringUtils.isBlank(testTapisLoginUserMapping))
    {
      Assert.fail("Missing environment variable. Please set env var: " + TAPIS_TEST_USERNAME_ENV_VAR);
    }
    if (StringUtils.isBlank(testTapisUserP))
    {
      Assert.fail("Missing environment variable. Please set env var: " + TAPIS_TEST_PASSWORD_ENV_VAR);
    }

    // Create the system with a static effectiveUserId, so we can test creating a system with credentials.
    sys0.setEffectiveUserId(staticEffUser);
    sys0.setDefaultAuthnMethod(AuthnMethod.PASSWORD);
    sys0.setHost(TAPIS_TEST_HOST_IP);
    sys0.setAuthnCredential(credGoodPasswd);
    svc.createSystem(rOwner1, sys0, skipCredCheckFalse, rawDataEmptyJson);
    TSystem tmpSys = svc.getSystem(rOwner1, sysId, null, false, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    Assert.assertNotNull(tmpSys, "Failed to create item: " + sysId);
    System.out.println("Found item: " + sysId);

    // Before patching to have dynamic effUser, test hostEval so we do not have to muck about with creds.
    // hostEval will always use current effUser and once system is dynamic it is extra work to create credentials.
    // -------------------------------
    // Test hostEval.
    // Note that we do this before the negative tests which delete the credentials.
    // -------------------------------
    // Test invalid env var names
    // Must not start with a number
    boolean pass = false;
    try
    {
      svc.hostEval(rOwner1, sysId, "1Invalid");
      Assert.fail("hostEval should have thrown an exception for invalid env var name");
    }
    catch (BadRequestException e)
    {
      String msg = e.getMessage();
      Assert.assertTrue(msg.contains("SYSLIB_ENV_VAR_INVALID"));
      pass = true;
    }
    Assert.assertTrue(pass);
    // Must contain only alphanumeric or underscore
    pass = false;
    try
    {
      svc.hostEval(rOwner1, sysId, "Invalid#2");
      Assert.fail("hostEval should have thrown an exception for invalid env var name");
    }
    catch (BadRequestException e)
    {
      String msg = e.getMessage();
      Assert.assertTrue(msg.contains("SYSLIB_ENV_VAR_INVALID"));
      pass = true;
    }
    Assert.assertTrue(pass);
    // Must not be blank
    pass = false;
    try
    {
      svc.hostEval(rOwner1, sysId, "");
      Assert.fail("hostEval should have thrown an exception for blank env var name");
    }
    catch (IllegalArgumentException e)
    {
      String msg = e.getMessage();
      Assert.assertTrue(msg.contains("SYSLIB_HOST_EVAL_NO_ENV_VAR"));
      pass = true;
    }
    Assert.assertTrue(pass);

    // Eval and check HOME
    String homeValue = svc.hostEval(rOwner1, sysId, "HOME");
    Assert.assertEquals(homeValue, String.format("/home/%s", testTapisLoginUserMapping));
    // Eval and check variable that probably is not set
    String emptyVarValue = svc.hostEval(rOwner1, sysId, "ADFASDFBDDSERZDFADSFADSF22314515");
    Assert.assertTrue(StringUtils.isBlank(emptyVarValue), "hostEval of unset env var should return empty string");

    // Cleanup any previous credentials for targetUser = staticEff user.
    svcCred.deleteUserCredential(rOwner1, sysId, staticEffUser);

    // Update the system to have a dynamic effectiveUserId. Use PATCH
    PatchSystem patchSystem = new PatchSystem(null, null, TSystem.APIUSERID_VAR, null, null, null, null, null, null,
                  null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null);
    svc.patchSystem(rOwner1, sysId, patchSystem, rawDataEmptyJson);
    tmpSys = svc.getSystem(rOwner1, sysId, null, false, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);

    // Test create with invalid credentials. No secrets are stored in SK and CredInfo record is not updated.
    Credential checkedCred = svcCred.createUserCredential(rOwner1, sysId, targetUser, reqCredFake, createTmsKeysFalse, skipCredCheckFalse, rawDataEmptyJson);
    Assert.assertEquals(checkedCred.getValidationResult(), Boolean.FALSE);

    // Test createCred and check with valid credentials
    // This is the call that creates a credInfo entry with a login mapping, it should replace the one with no login mapping.
    checkedCred = svcCred.createUserCredential(rOwner1, sysId, targetUser, reqCredGoodWithLoginMapping, createTmsKeysFalse, skipCredCheckFalse, rawDataEmptyJson);
    Assert.assertEquals(checkedCred.getValidationResult(), Boolean.TRUE);
    checkedCred = svcCred.checkUserCredential(rOwner1, sysId, targetUser, null);
    Assert.assertEquals(checkedCred.getValidationResult(), Boolean.TRUE);
    checkedCred = svcCred.checkUserCredential(rOwner1, sysId, targetUser, AuthnMethod.PASSWORD);
    Assert.assertEquals(checkedCred.getValidationResult(), Boolean.TRUE);

    // Test hostEval in the case where system has dynamic effUser and there is a loginUser mapping.
    // This was a bug in release 26Q1.0 Github issue: https://github.com/tapis-project/tapis-systems/issues/119
    homeValue = svc.hostEval(rOwner1, sysId, "HOME");
    Assert.assertEquals(homeValue, String.format("/home/%s", testTapisLoginUserMapping));

    // Negative credential tests
    // Check with different authnMethod. Should throw NotAuthorized
    pass = false;
    try
    {
      checkedCred = svcCred.checkUserCredential(rOwner1, sysId, targetUser, AuthnMethod.PKI_KEYS);
      Assert.fail("System checkUserCredential call should have thrown an exception when credentials do not exist");
    }
    catch (Exception e)
    {
      String msg = e.getMessage();
      Assert.assertTrue(msg.contains("SYSLIB_CRED_NOT_FOUND"));
      pass = true;
    }
    Assert.assertTrue(pass);

    // Check that check for non-existent user with no credentials fails.
    pass = false;
    try
    {
      checkedCred = svcCred.checkUserCredential(rOwner1, sysId, "testuser_99999999_no_such_user", null);
      Assert.fail("System checkUserCredential call should have thrown an exception when user and credentials do not exist");
    }
    catch (Exception e)
    {
      String msg = e.getMessage();
      Assert.assertTrue(msg.contains("SYSLIB_CRED_NOT_FOUND"));
      pass = true;
    }
    Assert.assertTrue(pass);
  }

  // Test credential verification for S3 - local ceph server
  @Test
  public void testCredCheckS3() throws Exception
  {
    TSystem sys0 = s3System1;
    sys0.setEffectiveUserId(TSystem.APIUSERID_VAR);
    sys0.setDefaultAuthnMethod(AuthnMethod.ACCESS_KEY);
    sys0.setHost(TAPIS_TEST_S3_HOST);
    svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson);
    TSystem tmpSys = svc.getSystem(rOwner1, sys0.getId(), null, false, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    Assert.assertNotNull(tmpSys, "Failed to create item: " + sys0.getId());
    System.out.println("Found item: " + sys0.getId());

    String targetUser = owner1;
    if (StringUtils.isBlank(testS3Key) || StringUtils.isBlank(testS3Secret))
    {
      Assert.fail("Missing cred environment variable. Please set env variables: " + TAPIS_TEST_S3_KEY_ENV_VAR + " and " + TAPIS_TEST_S3_SECRET_ENV_VAR);
    }

    // Cleanup any previous credentials
    svcCred.deleteUserCredential(rOwner1, sys0.getId(), targetUser);

    // Test create with invalid credentials
    Credential checkedCred = svcCred.createUserCredential(rOwner1, sys0.getId(), targetUser, reqCreateCredFakeS3, createTmsKeysFalse, skipCredCheckFalse, rawDataEmptyJson);
    Assert.assertEquals(checkedCred.getValidationResult(), Boolean.FALSE);

    // Using valid credentials should succeed.
    sys0.setAuthnCredential(credGoodS3);

    // Test create and check with valid credentials
    checkedCred = svcCred.createUserCredential(rOwner1, sys0.getId(), targetUser, reqCreateCredGoodS3, createTmsKeysFalse, skipCredCheckFalse, rawDataEmptyJson);
    Assert.assertEquals(checkedCred.getValidationResult(), Boolean.TRUE);
    checkedCred = svcCred.checkUserCredential(rOwner1, sys0.getId(), targetUser, null);
    Assert.assertEquals(checkedCred.getValidationResult(), Boolean.TRUE);
    checkedCred = svcCred.checkUserCredential(rOwner1, sys0.getId(), targetUser, AuthnMethod.ACCESS_KEY);
    Assert.assertEquals(checkedCred.getValidationResult(), Boolean.TRUE);

    // Check with different authnMethod. Should throw NotAuthorized
    try
    {
      checkedCred = svcCred.checkUserCredential(rOwner1, sys0.getId(), targetUser, AuthnMethod.PASSWORD);
      Assert.fail("System checkUserCredential call should have thrown an exception when credentials do not exist");
    }
    catch (Exception e)
    {
      String msg = e.getMessage();
      Assert.assertTrue(msg.contains("SYSLIB_CRED_NOT_FOUND"));
    }
  }

  // Test to verify that we can process ssh keypairs of various types and use them to connect to a remote host.
  //  Assumes $TAPIS_VM_TESTUSER_NAME is set up on the test host vm with an authorizedkeys file including the public
  //  key for all key-pairs being tested.
  @Test
  public void testCredCheckSSHByKeyType() throws Exception
  {
    // Get local test dir, test VM host, username and password from environment
    String localTestFileDir = System.getenv(TAPIS_TEST_KEYS_DIR_ENV_VAR);
    String loginUser = System.getenv(TAPIS_TEST_USERNAME_ENV_VAR);
    String testHost = System.getenv(TAPIS_TEST_HOST_ENV_VAR);
    if (StringUtils.isBlank(loginUser))
    {
      Assert.fail("Missing environment variable. Please set env var: " + TAPIS_TEST_USERNAME_ENV_VAR);
    }
    if (StringUtils.isBlank(localTestFileDir))
    {
      Assert.fail("Missing environment variable. Please set env var: " + TAPIS_TEST_KEYS_DIR_ENV_VAR);
    }
    if (StringUtils.isBlank(testHost))
    {
      Assert.fail("Missing environment variable. Please set env var: " + TAPIS_TEST_HOST_ENV_VAR);
    }

    TSystem sys0 = systems[40];
    sys0.setEffectiveUserId(TSystem.APIUSERID_VAR);
    sys0.setDefaultAuthnMethod(AuthnMethod.PKI_KEYS);
    sys0.setHost(testHost);
    svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson);
    TSystem tmpSys = svc.getSystem(rOwner1, sys0.getId(), null, false, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    Assert.assertNotNull(tmpSys, "Failed to create item: " + sys0.getId());
    System.out.println("Found item: " + sys0.getId());

    runSSHKeyTest("sshkeygen_rsa_pem", localTestFileDir, loginUser, sys0);
    runSSHKeyTest("sshkeygen_rsa", localTestFileDir, loginUser, sys0);
    runSSHKeyTest("tms_rsa", localTestFileDir, loginUser, sys0);
    runSSHKeyTest("tms_ed25519", localTestFileDir, loginUser, sys0);
    runSSHKeyTest("sshkeygen_ed25519", localTestFileDir, loginUser, sys0); // OPENSSH type key
    runSSHKeyTest("sshkeygen_ecdsa", localTestFileDir, loginUser, sys0); // OPENSSH type key
  }

  // Test retrieving a system including default authn method
  //   and test retrieving for specified authn method.
  @Test
  public void testGetSystem() throws Exception
  {
    TSystem sys0 = systems[1];
    sys0.setJobCapabilities(capList1);
    Credential cred0 = fakeCredNoLoginUserMapping;
    sys0.setAuthnCredential(cred0);
    svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson);
    // Retrieve system as owner, without and with requireExecPerm
    TSystem tmpSys = svc.getSystem(rOwner1, sys0.getId(), null, false, false,
                      null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    checkCommonSysAttrs(sys0, tmpSys);
    checkEnvVarDefaults(tmpSys);
    tmpSys = svc.getSystem(rOwner1, sys0.getId(), null, true, false, null,
                           sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    checkCommonSysAttrs(sys0, tmpSys);
    // Retrieve the system including the credential using the default authn method defined for the system
    // Use files service AuthenticatedUser since only certain services can retrieve the cred.
    tmpSys = svc.getSystem(rFilesSvcOwner1, sys0.getId(), null, false, true,
              null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    checkCommonSysAttrs(sys0, tmpSys);
    // Verify credentials. Only cred for default authnMethod is returned. In this case PKI_KEYS.
    Credential cred = tmpSys.getAuthnCredential();
    Assert.assertNotNull(cred, "AuthnCredential should not be null");
    Assert.assertEquals(cred.getAuthnMethod(), AuthnMethod.PKI_KEYS);
    Assert.assertEquals(cred.getPrivateKey(), cred0.getPrivateKey());
    Assert.assertEquals(cred.getPublicKey(), cred0.getPublicKey());
    Assert.assertNull(cred.getPassword(), "AuthnCredential password should be null");
    Assert.assertNull(cred.getAccessKey(), "AuthnCredential access key should be null");
    Assert.assertNull(cred.getAccessSecret(), "AuthnCredential access secret should be null");
    Assert.assertNull(cred.getCertificate(), "AuthnCredential certificate should be null");

    // Test retrieval using specified authn method
    tmpSys = svc.getSystem(rFilesSvcOwner1, sys0.getId(), AuthnMethod.PASSWORD, false, true,
              null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    System.out.println("Found item: " + sys0.getId());
    // Verify credentials. Only cred for default authnMethod is returned. In this case PASSWORD.
    cred = tmpSys.getAuthnCredential();
    Assert.assertNotNull(cred, "AuthnCredential should not be null");
    Assert.assertEquals(cred.getAuthnMethod(), AuthnMethod.PASSWORD);
    Assert.assertEquals(cred.getPassword(), cred0.getPassword());
    Assert.assertNull(cred.getPrivateKey(), "AuthnCredential private key should be null");
    Assert.assertNull(cred.getPublicKey(), "AuthnCredential public key should be null");
    Assert.assertNull(cred.getAccessKey(), "AuthnCredential access key should be null");
    Assert.assertNull(cred.getAccessSecret(), "AuthnCredential access secret should be null");
    Assert.assertNull(cred.getCertificate(), "AuthnCredential certificate should be null");
  }

  // Test updating a system using put
  // Both update of all possible attributes (except dtnSystemId) and only some attributes
  @Test
  public void testPutSystem() throws Exception
  {
    TSystem sys0 = systems[25];
    String systemId = sys0.getId();
    sys0.setJobRuntimes(jobRuntimes1);
    sys0.setBatchLogicalQueues(logicalQueueList1);
    sys0.setJobCapabilities(capList1);
    String rawDataCreate = "{\"testPut\": \"0-create1\"}";
    svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataCreate);
    TSystem tmpSys = svc.getSystem(rOwner1, systemId, null, false, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    // Get last updated timestamp
    LocalDateTime updated = LocalDateTime.ofInstant(tmpSys.getUpdated(), ZoneOffset.UTC);
    String updatedStr1 = TapisUtils.getSQLStringFromUTCTime(updated);
    Thread.sleep(300);

    // Create putSystem where all updatable attributes are changed
    String rawDataPut = "{\"testPut\": \"1-put1\"}";
    TSystem putSystem = IntegrationUtils.makePutSystemFull(testKey, tmpSys);

    // Update using PUT
    svc.putSystem(rOwner1, putSystem, skipCredCheckTrue, rawDataPut);
    tmpSys = svc.getSystem(rOwner1, sys0.getId(), null, false, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);

    // Get last updated timestamp
    updated = LocalDateTime.ofInstant(tmpSys.getUpdated(), ZoneOffset.UTC);
    String updatedStr2 = TapisUtils.getSQLStringFromUTCTime(updated);
    // Make sure update timestamp has been modified
    System.out.println("Updated timestamp before: " + updatedStr1 + " after: " + updatedStr2);
    Assert.assertNotEquals(updatedStr1, updatedStr2, "Update timestamp was not updated. Both are: " + updatedStr1);

    // Update original definition with modified values, so we can use the checkCommon method.
    sys0.setDescription(description2);
    sys0.setHost(hostname2);
    sys0.setDefaultAuthnMethod(prot2.getAuthnMethod());
    sys0.setPort(prot2.getPort());
    sys0.setUseProxy(prot2.isUseProxy());
    sys0.setProxyHost(prot2.getProxyHost());
    sys0.setProxyPort(prot2.getProxyPort());
    sys0.setMpiCmd(mpiCmd2);
    sys0.setJobWorkingDir(jobWorkingDir2);
    sys0.setJobEnvVariables(jobEnvVariables2);
    sys0.setJobMaxJobs(jobMaxJobs2);
    sys0.setJobMaxJobsPerUser(jobMaxJobsPerUser2);
    sys0.setBatchScheduler(batchScheduler2);
    sys0.setBatchDefaultLogicalQueue(batchDefaultLogicalQueue2);
    sys0.setBatchSchedulerProfile(batchSchedulerProfile2);
    sys0.setTags(tags2);
    sys0.setNotes(notes2);
    sys0.setImportRefId(importRefId2);
    sys0.setJobRuntimes(jobRuntimes2);
    sys0.setBatchLogicalQueues(logicalQueueList2);
    sys0.setJobCapabilities(capList2);
    // Check common system attributes:
    checkCommonSysAttrs(sys0, tmpSys);
    // Retrieve and display history for manual checking of system history records
    displaySystemHistory(rOwner1, sys0.getId());
  }

  // Test updating a system using patch
  // Both update of all possible attributes and only some attributes
  @Test
  public void testPatchSystem() throws Exception
  {
    TSystem sys0 = systems[13];
    String systemId = sys0.getId();
    sys0.setJobRuntimes(jobRuntimes1);
    sys0.setBatchLogicalQueues(logicalQueueList1);
    sys0.setJobCapabilities(capList1);
    String rawDataCreate = "{\"testUpdate\": \"0-create1\"}";
    svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataCreate);
    TSystem tmpSys = svc.getSystem(rOwner1, systemId, null, false, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    // Get last updated timestamp
    LocalDateTime updated = LocalDateTime.ofInstant(tmpSys.getUpdated(), ZoneOffset.UTC);
    String updatedStr1 = TapisUtils.getSQLStringFromUTCTime(updated);
    // Pause briefly to make sure updated timestamp changes for patch
    Thread.sleep(300);

    // Create patchSystem where all updatable attributes are changed
    String rawDataPatch = "{\"testUpdate\": \"1-patch1\"}";
    PatchSystem patchSystemFull = IntegrationUtils.makePatchSystemFull(testKey, systemId);

    // Update using patchSys
    svc.patchSystem(rOwner1, systemId, patchSystemFull, rawDataPatch);
    TSystem tmpSysFull = svc.getSystem(rOwner1, systemId, null, false, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);

    // Get last updated timestamp
    updated = LocalDateTime.ofInstant(tmpSysFull.getUpdated(), ZoneOffset.UTC);
    String updatedStr2 = TapisUtils.getSQLStringFromUTCTime(updated);
    // Make sure update timestamp has been modified
    System.out.println("Updated timestamp before: " + updatedStr1 + " after: " + updatedStr2);
    Assert.assertNotEquals(updatedStr1, updatedStr2, "Update timestamp was not updated. Both are: " + updatedStr1);

    // Update original definition with patched values, so we can use the checkCommon method.
    sys0.setDescription(description2);
    sys0.setHost(hostname2);
    sys0.setEffectiveUserId(effectiveUserId2);
    sys0.setDefaultAuthnMethod(prot2.getAuthnMethod());
    sys0.setPort(prot2.getPort());
    sys0.setUseProxy(prot2.isUseProxy());
    sys0.setProxyHost(prot2.getProxyHost());
    sys0.setProxyPort(prot2.getProxyPort());
    sys0.setMpiCmd(mpiCmd2);
    sys0.setJobWorkingDir(jobWorkingDir2);
    sys0.setJobEnvVariables(jobEnvVariables2);
    sys0.setJobMaxJobs(jobMaxJobs2);
    sys0.setJobMaxJobsPerUser(jobMaxJobsPerUser2);
    sys0.setBatchScheduler(batchScheduler2);
    sys0.setBatchDefaultLogicalQueue(batchDefaultLogicalQueue2);
    sys0.setBatchSchedulerProfile(batchSchedulerProfile2);
    sys0.setTags(tags2);
    sys0.setNotes(notes2);
    sys0.setImportRefId(importRefId2);
    sys0.setJobRuntimes(jobRuntimes2);
    sys0.setBatchLogicalQueues(logicalQueueList2);
    sys0.setJobCapabilities(capList2);
    // Check common system attributes:
    checkCommonSysAttrs(sys0, tmpSysFull);

    // Retrieve and display history for manual checking of system history records
    displaySystemHistory(rOwner1, systemId);

    // Test updating just a few attributes
    sys0 = systems[22];
    systemId = sys0.getId();
    sys0.setJobRuntimes(jobRuntimes1);
    sys0.setBatchLogicalQueues(logicalQueueList1);
    sys0.setJobCapabilities(capList1);
    rawDataCreate = "{\"testUpdate\": \"0-create2\"}";
    svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataCreate);
    // Create patchSystem where some attributes are changed
    //   * Some attributes are to be updated: description, authnMethod, runtimeList, jobMaxJobsPerUser
    String rawDataPatch2 = "{\"testUpdate\": \"1-patch2\"}";
    PatchSystem patchSystemPartial = IntegrationUtils.makePatchSystemPartial(testKey, systemId);

    // Update using patchSys
    svc.patchSystem(rOwner1, systemId, patchSystemPartial, rawDataPatch2);
    TSystem tmpSysPartial = svc.getSystem(rOwner1, systemId, null, false, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);

    // Update original definition with patched values, so we can use the checkCommon method.
    sys0.setDescription(description2);
    sys0.setDefaultAuthnMethod(prot2.getAuthnMethod());
    sys0.setMpiCmd(mpiCmd2);
    sys0.setJobMaxJobsPerUser(jobMaxJobsPerUser2);
    sys0.setJobRuntimes(jobRuntimes2);
    // Check common system attributes:
    checkCommonSysAttrs(sys0, tmpSysPartial);
    // Retrieve and display history for manual checking of system history records
    displaySystemHistory(rOwner1, systemId);
  }

  // Test changing system owner
  // Check that credInfo record gets created and then changed as owner changes.
  // Check that shares and perms remain in place.
  // Check that new owner can unshare from old owner
  @Test
  public void testChangeSystemOwner() throws Exception
  {
    TSystem sys0 = systems[15];
    sys0.setJobCapabilities(capList1);
    String rawDataCreate = "{\"testChangeOwner\": \"0-create\"}";
    String newOwnerName = testUser2;
    String thirdUser = testUser3;
    TSystem tmpSys = svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataCreate);
    String origSysOwner = tmpSys.getOwner();
    String sysId = tmpSys.getId();
    String effUser = tmpSys.getEffectiveUserId();
    boolean isStaticEffUser = !tmpSys.isDynamicEffectiveUser();
    // Make sure we have a credInfo record as expected.
    CredentialInfo credInfo = dao.getCredInfo(tenantName, sysId, origSysOwner, isStaticEffUser);
    Assert.assertNotNull(credInfo, "No CredInfo created");
    Assert.assertEquals(credInfo.getTapisUser(), origSysOwner);
    Assert.assertEquals(credInfo.getHostLoginUser(), effUser);
    Assert.assertTrue(StringUtils.isBlank(credInfo.getLoginUserMapping()));
    Assert.assertEquals(credInfo.getCredTargetUser(), effUser);
    Assert.assertFalse(credInfo.hasCredentials(), "hasCredentials should be false");
    // Grant shares and perms to old owner and a third user
    svc.grantUserPermissions(rOwner1, sysId, owner1, testPermsREADMODIFY, rawDataEmptyJson);
    svc.grantUserPermissions(rOwner1, sysId, thirdUser, testPermsREADMODIFY, rawDataEmptyJson);
    String rawDataShare = "{\"users\": [\"" + owner1 + "\", \"" + thirdUser + "\"]}";
    SystemShare sysShare = TapisGsonUtils.getGson().fromJson(rawDataShare, SystemShare.class);
    svc.shareSystem(rOwner1, sysId, sysShare);
    // NOTE: We do not test sharing publicly because it can interfere with other tests when run concurrently.
    //       Instead, do manualy testing.
//    svc.shareSystemPublicly(rOwner1, sysId);
    tmpSys = svc.getSystem(rOwner1, sysId, null, false, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoTrue);
    sysShare = svc.getSystemShare(rOwner1, sysId);
    Set<Permission> userPerms = svc.getUserPermissions(rOwner1, sysId, owner1);
    userPerms = svc.getUserPermissions(rOwner1, sysId, thirdUser);

    // Change owner using api
    svc.changeSystemOwner(rOwner1, sysId, newOwnerName);
    tmpSys = svc.getSystem(rTestUser2, sysId, null, false, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoTrue);
    Assert.assertEquals(tmpSys.getOwner(), newOwnerName);
    // Check that old credInfo removed and new one created
    credInfo = dao.getCredInfo(tenantName, sysId, origSysOwner, isStaticEffUser);
    Assert.assertNull(credInfo, "CredInfo for original owner not deleted");
    credInfo = dao.getCredInfo(tenantName, sys0.getId(), newOwnerName, isStaticEffUser);
    Assert.assertNotNull(credInfo, "No CredInfo created");
    Assert.assertEquals(credInfo.getTapisUser(), newOwnerName);
    Assert.assertEquals(credInfo.getHostLoginUser(), effUser);
    Assert.assertTrue(StringUtils.isBlank(credInfo.getLoginUserMapping()));
    Assert.assertEquals(credInfo.getCredTargetUser(), effUser);
    Assert.assertFalse(credInfo.hasCredentials(), "hasCredentials should be false");

    // Check that shares and perms still in place.
    // Check expected auxiliary updates have happened
    // NOTE: We do not test sharing publically because it can interfere with other tests when run concurrently.
    //       Instead, do manualy testing.
    // System should still be public
//    Assert.assertTrue(tmpSys.isPublic());
    // New owner should be able to retrieve permissions and old perms should be in place
    userPerms = svc.getUserPermissions(rTestUser2, sysId, owner1);
    Assert.assertNotNull(userPerms, "Null returned when retrieving perms.");
    Assert.assertTrue(userPerms.contains(Permission.READ));
    Assert.assertTrue(userPerms.contains(Permission.MODIFY));
    userPerms = svc.getUserPermissions(rTestUser2, sysId, thirdUser);
    Assert.assertNotNull(userPerms, "Null returned when retrieving perms.");
    Assert.assertTrue(userPerms.contains(Permission.READ));
    Assert.assertTrue(userPerms.contains(Permission.MODIFY));
    // Old shares should also be in place
    sysShare = svc.getSystemShare(rTestUser2, sysId);
    var userList = sysShare.getUserList();
    Assert.assertTrue(userList.contains(owner1));
    Assert.assertTrue(userList.contains(thirdUser));
    // Now revoke perms from old owner
    svc.revokeUserPermissions(rTestUser2, sysId, owner1, testPermsREADMODIFY, rawDataEmptyJson);

    // Unshare from old owner and confirm it happened
    rawDataShare = "{\"users\": [\"" + owner1 + "\"]}";
    sysShare = TapisGsonUtils.getGson().fromJson(rawDataShare, SystemShare.class);
    svc.unshareSystem(rTestUser2, sysId, sysShare);
    sysShare = svc.getSystemShare(rTestUser2, sysId);
    Assert.assertFalse(sysShare.getUserList().contains(owner1));

    // Original owner should not be able to modify system
    try {
      svc.deleteSystem(rOwner1, sys0.getId());
      Assert.fail("Original owner should not have permission to update system after change of ownership. System name: " + sys0.getId() +
            " Old owner: " + rOwner1.getOboUserId() + " New Owner: " + newOwnerName);
    } catch (Exception e) {
      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_UNAUTH"));
    }
    // Original owner should not be able to read system
    try {
      tmpSys = svc.getSystem(rOwner1, sys0.getId(), null, false, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoTrue);
      Assert.fail("Original owner should not have permission to read system after change of ownership. System name: " + sys0.getId() +
            " Old owner: " + rOwner1.getOboUserId() + " New Owner: " + newOwnerName);
    } catch (Exception e) {
      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_UNAUTH"));
    }
  }

  // Check that when a system is created variable substitution is correct for:
  //   owner, effectiveUser, bucketName, rootDir, jobWorkingDir
  // And when system is retrieved effectiveUserId is resolved
  @Test
  public void testGetSystemWithVariables() throws Exception
  {
    TSystem sys0 = systems[7];
    sys0.setOwner(TSystem.APIUSERID_VAR);
    sys0.setEffectiveUserId("${owner}");
    sys0.setBucketName("bucket8-${tenant}-${apiUserId}");
    sys0.setRootDir("/root8/${tenant}");
    sys0.setJobWorkingDir("jobWorkDir8/${owner}/${tenant}/${apiUserId}");
    svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson);
    TSystem tmpSys = svc.getSystem(rOwner1, sys0.getId(), null, false, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    Assert.assertNotNull(tmpSys, "Failed to create item: " + sys0.getId());
    System.out.println("Found item: " + sys0.getId());
    String effectiveUserId = owner1;
    String bucketName = "bucket8-" + tenantName + "-" + effectiveUserId;
    String rootDir = "/root8/" + tenantName;
    String jobWorkingDir = "jobWorkDir8/" + owner1 + "/" + tenantName + "/" + effectiveUserId;
    Assert.assertEquals(tmpSys.getId(), sys0.getId());
    Assert.assertEquals(tmpSys.getDescription(), sys0.getDescription());
    Assert.assertEquals(tmpSys.getSystemType().name(), sys0.getSystemType().name());
    Assert.assertEquals(tmpSys.getOwner(), owner1);
    Assert.assertEquals(tmpSys.getHost(), sys0.getHost());
    Assert.assertEquals(tmpSys.getEffectiveUserId(), effectiveUserId);
    Assert.assertEquals(tmpSys.getDefaultAuthnMethod().name(), sys0.getDefaultAuthnMethod().name());
    Assert.assertEquals(tmpSys.isEnabled(), sys0.isEnabled());
    Assert.assertEquals(tmpSys.getBucketName(), bucketName);
    Assert.assertEquals(tmpSys.getRootDir(), rootDir);
    Assert.assertEquals(tmpSys.getJobWorkingDir(), jobWorkingDir);
    Assert.assertEquals(tmpSys.getPort(), sys0.getPort());
    Assert.assertEquals(tmpSys.isUseProxy(), sys0.isUseProxy());
    Assert.assertEquals(tmpSys.getProxyHost(), sys0.getProxyHost());
    Assert.assertEquals(tmpSys.getProxyPort(), sys0.getProxyPort());
    // Set effectiveUserId to dynamic user and verify effUsr is resolved
    tmpSys.setEffectiveUserId(TSystem.APIUSERID_VAR);
    svc.putSystem(rOwner1, tmpSys, true, rawDataEmptyJson);
    // Get with resolve
    tmpSys = svc.getSystem(rOwner1, sys0.getId(), null, false, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    Assert.assertNotNull(tmpSys, "Failed to get item: " + sys0.getId());
    Assert.assertEquals(tmpSys.getEffectiveUserId(), rOwner1.getJwtUserId());
  }

  // Check use of HOST_EVAL in rootDir during system creation
  // Requires env variables:
  //   TAPIS_SITE_ID=tacc
  //   TAPIS_TENANT_SVC_BASEURL=https://admin.develop.tapis.io
  //   TAPIS_SERVICE_PASSWORD=****
  //   TAPIS_VM_TESTUSER_NAME=testuser3
  //   TAPIS_VM_TESTUSER_PASSWORD=****
  // Uses systems[33,35,36,37,38,39]
  @Test
  public void testCreateSystemResolveRootDir() throws Exception
  {
    // Set up for evaluating HOST_EVAL. Tapis will need to ssh to the host.
    // Get username and password from environment
    String loginUser = System.getenv(TAPIS_TEST_USERNAME_ENV_VAR);
    String testTapisUserP = System.getenv(TAPIS_TEST_PASSWORD_ENV_VAR);
    if (StringUtils.isBlank(loginUser))
    {
      Assert.fail("Missing environment variable. Please set env var: " + TAPIS_TEST_USERNAME_ENV_VAR);
    }
    if (StringUtils.isBlank(testTapisUserP))
    {
      Assert.fail("Missing environment variable. Please set env var: " + TAPIS_TEST_PASSWORD_ENV_VAR);
    }
    String systemOwner = owner1;
//    reqCreateGoodPassword
//    Credential cred0 = new Credential(null, null, null, null, null, testTapisUserP, null, null, null, null, null, null, null, null, null, null);

    // Test case data
    // Positive cases
    String testRootDir1 = "HOST_EVAL($HOME)/test/${owner}";
    String resultRootDir1 = String.format("/home/%s/test/%s", loginUser, systemOwner);
    String testRootDir2 = "/HOST_EVAL(HOME)/test/${owner}";
    String resultRootDir2 = String.format("/home/%s/test/%s", loginUser, systemOwner);
    String testRootDir3 = "/HOST_EVAL($MY_MISSING_VAR, tmp)/test";
    String resultRootDir3 = "/tmp/test";
    String testRootDir4 = "/HOST_EVAL($MY_MISSING_VAR, /tmp)/test";
    String resultRootDir4 = "/tmp/test";
    String testRootDir5 = "/HOST_EVAL($USER)/test/${tenant}/${owner}/${apiUserId}";
    String resultRootDir5 = String.format("/%s/test/%s/%s/%s", loginUser, tenantName, systemOwner, systemOwner);
    // Negative cases
    String testRootDirBad1 = "HOST_EVAL($MY_MISSING_VAR)";

    // Positive cases
    testResolveRootDir(systems[33], loginUser, credGoodPasswd, testRootDir1, resultRootDir1);
    testResolveRootDir(systems[35], loginUser, credGoodPasswd, testRootDir2, resultRootDir2);
    testResolveRootDir(systems[36], loginUser, credGoodPasswd, testRootDir3, resultRootDir3);
    testResolveRootDir(systems[37], loginUser, credGoodPasswd, testRootDir4, resultRootDir4);
    testResolveRootDir(systems[38], loginUser, credGoodPasswd, testRootDir5, resultRootDir5);

    // Negative cases
    boolean pass = false;

    // Check that if env var is not defined and no default provided then error includes correct message
    TSystem sys0 = systems[39];
    sys0.setHost(TAPIS_TEST_HOST_IP);
    sys0.setEffectiveUserId(loginUser);
    sys0.setDefaultAuthnMethod(AuthnMethod.PASSWORD);
    sys0.setAuthnCredential(credGoodPasswd);
    sys0.setRootDir(testRootDirBad1);
    try { svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson); }
    catch (Exception e)
    {
      // Check that error message contains expected strings
      Assert.assertTrue(e.getMessage().contains("SYSLIB_HOST_EVAL_RESOLVE_EMPTY"));
      pass = true;
    }
    Assert.assertTrue(pass);
    pass = false;
  }

  @Test
  public void testGetSystems() throws Exception
  {
    TSystem sys0 = systems[4];
    svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson);
    List<TSystem> systems = svc.getSystems(rOwner1, searchListNull, limitNone, orderByListNull, skipZero,
                                           startAferEmpty, showDeletedFalse, listTypeNull,
                                           hasCredentialsNull, fetchShareInfoFalse, impersonationIdNull);
    Assert.assertNotNull(systems, "getSystems returned null");
    Assert.assertFalse(systems.isEmpty(), "getSystems returned empty list");
    for (TSystem system : systems) {
      System.out.println("Found item with id: " + system.getId() + " and name: " + system.getId());
    }
    // Check that setting limit = 0 returns an empty list
    systems = svc.getSystems(rOwner1, searchListNull, limitZero, orderByListNull, skipZero,
                             startAferEmpty, showDeletedFalse, listTypeNull,
                             hasCredentialsNull, fetchShareInfoFalse, impersonationIdNull);
    Assert.assertTrue(systems.isEmpty(), "getSystems with limit=0 did not return an empty list");
  }

  // Test getSystems using listType parameter
  //   also test impersonation by tenant admin user or a service.
  @Test
  public void testGetSystemsByListType() throws Exception
  {
    var sharedIDs = new HashSet<String>();
    // Create 4 systems.
    // One owned by owner3
    // One owned by owner4 with READ permission granted to owner3
    // One owned by owner5 and shared with owner3
    // One owned by owner6 and shared publicly
    TSystem sys0;
    sys0 = systems[3]; sys0.setOwner(owner3); svc.createSystem(rOwner3, sys0, skipCredCheckTrue, rawDataEmptyJson);
    sys0 = systems[30]; sys0.setOwner(owner4); svc.createSystem(rOwner4, sys0, skipCredCheckTrue, rawDataEmptyJson);
    sys0 = systems[31]; sys0.setOwner(owner5); svc.createSystem(rOwner5, sys0, skipCredCheckTrue, rawDataEmptyJson);
    sharedIDs.add(sys0.getId());
    sys0 = systems[32]; sys0.setOwner(owner6); svc.createSystem(rOwner6, sys0, skipCredCheckTrue, rawDataEmptyJson);

    // owner4 grants READ permission to owner3
    svc.grantUserPermissions(rOwner4, systems[30].getId(), owner3, testPermsREAD, rawDataEmptyJson);
    // owner5 shares with owner3
    String rawDataShare = "{\"users\": [\"" + owner3 + "\"]}";
    SystemShare systemShare = TapisGsonUtils.getGson().fromJson(rawDataShare, SystemShare.class);
    svc.shareSystem(rOwner5, systems[31].getId(), systemShare);
    // owner6 makes system public
    svc.shareSystemPublicly(rOwner6, systems[32].getId());

    List<TSystem> systems;
    // OWNED - should return 1
    systems = svc.getSystems(rOwner3, searchListNull, limitNone, orderByListNull, skipZero, startAferEmpty,
            showDeletedFalse, listTypeOwned.name(), hasCredentialsNull, fetchShareInfoFalse, impersonationIdNull);
    Assert.assertNotNull(systems, "Returned list of systems should not be null");
    System.out.printf("getSystems returned %d items using listType = %s%n", systems.size(), listTypeOwned);
    Assert.assertEquals(systems.size(), 1, "Wrong number of returned systems for listType=" + listTypeOwned);
    // PUBLIC - should return 1
    systems = svc.getSystems(rOwner3, searchListNull, limitNone, orderByListNull, skipZero, startAferEmpty,
            showDeletedFalse, listTypePublic.name(), hasCredentialsNull, fetchShareInfoFalse, impersonationIdNull);
    Assert.assertNotNull(systems, "Returned list of systems should not be null");
    System.out.printf("getSystems returned %d items using listType = %s%n", systems.size(), listTypePublic);
    Assert.assertEquals(systems.size(), 1, "Wrong number of returned systems for listType=" + listTypePublic);

    // SHARED_DIRECT - should return 1 (1 shared by owner5)
    systems = svc.getSystems(rOwner3, searchListNull, limitNone, orderByListNull, skipZero, startAferEmpty,
            showDeletedFalse, listTypeSharedDirect.name(), hasCredentialsNull, fetchShareInfoTrue, impersonationIdNull);
    Assert.assertNotNull(systems, "Returned list of systems should not be null");
    System.out.printf("getSystems returned %d items using listType = %s%n", systems.size(), listTypeSharedDirect);
    Assert.assertEquals(systems.size(), 1, "Wrong number of returned systems for listType=" + listTypeSharedDirect);

    // MINE - should return 2 (1 owned by owner3 and 1 shared by owner5)
    systems = svc.getSystems(rOwner3, searchListNull, limitNone, orderByListNull, skipZero, startAferEmpty,
            showDeletedFalse, listTypeMine.name(), hasCredentialsNull, fetchShareInfoFalse, impersonationIdNull);
    Assert.assertNotNull(systems, "Returned list of systems should not be null");
    System.out.printf("getSystems returned %d items using listType = %s%n", systems.size(), listTypeMine);
    Assert.assertEquals(systems.size(), 2, "Wrong number of returned systems for listType=" + listTypeMine);

    // READ_PERM - should return 1 (1 granted by owner4)
    systems = svc.getSystems(rOwner3, searchListNull, limitNone, orderByListNull, skipZero, startAferEmpty,
            showDeletedFalse, listTypeReadPerm.name(), hasCredentialsNull, fetchShareInfoTrue, impersonationIdNull);
    Assert.assertNotNull(systems, "Returned list of systems should not be null");
    System.out.printf("getSystems returned %d items using listType = %s%n", systems.size(), listTypeSharedDirect);
    Assert.assertEquals(systems.size(), 1, "Wrong number of returned systems for listType=" + listTypeReadPerm);

    // ALL - should return 4
    systems = svc.getSystems(rOwner3, searchListNull, limitNone, orderByListNull, skipZero, startAferEmpty,
            showDeletedFalse, listTypeAll.name(), hasCredentialsNull, fetchShareInfoFalse, impersonationIdNull);
    Assert.assertNotNull(systems, "Returned list of systems should not be null");
    System.out.printf("getSystems returned %d items using listType = %s%n", systems.size(), listTypeAll);
    Assert.assertEquals(systems.size(), 4, "Wrong number of returned systems for listType=" + listTypeAll);

    // Test tenant admin impersonating rOwner5 - should see 2 (1 owned + 1 public)
    systems = svc.getSystems(rAdminUser, searchListNull, limitNone, orderByListNull, skipZero, startAferEmpty,
                             showDeletedFalse, listTypeAll.name(), hasCredentialsNull, fetchShareInfoFalse, owner5);
    Assert.assertNotNull(systems, "Returned list of systems should not be null");
    System.out.printf("getSystems returned %d items using listType = %s%n", systems.size(), listTypeAll);
    Assert.assertEquals(systems.size(), 2, "Wrong number of returned systems tenant for admin impersonation");

    // Test service impersonating rOwner5 - should see 2 (1 owned + 1 public)
    systems = svc.getSystems(rJobsSvcOwner1, searchListNull, limitNone, orderByListNull, skipZero, startAferEmpty,
                             showDeletedFalse, listTypeAll.name(), hasCredentialsNull, fetchShareInfoFalse, owner5);
    Assert.assertNotNull(systems, "Returned list of systems should not be null");
    System.out.printf("getSystems returned %d items using listType = %s%n", systems.size(), listTypeAll);
    Assert.assertEquals(systems.size(), 2, "Wrong number of returned systems for service impersonation");


  }

  // Check that user only sees systems they are authorized to see.
  //   and same for a service when it is calling with oboUser (i.e. not as itself).
  @Test
  public void testGetSystemsAuth() throws Exception
  {
    // Create 3 systems, 2 of which are owned by testUser4.
    TSystem sys0 = systems[16];
    String sys1Name = sys0.getId();
    sys0.setOwner(rTestUser4.getOboUserId());
    svc.createSystem(rTestUser4, sys0, skipCredCheckTrue, rawDataEmptyJson);
    sys0 = systems[17];
    String sys2Name = sys0.getId();
    sys0.setOwner(rTestUser4.getOboUserId());
    svc.createSystem(rTestUser4, sys0, skipCredCheckTrue, rawDataEmptyJson);
    sys0 = systems[18];
    svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson);
    // When retrieving systems as testUser4 only 2 should be returned
    List<TSystem> systems = svc.getSystems(rTestUser4, searchListNull, limitNone, orderByListNull, skipZero,
                                           startAferEmpty, showDeletedFalse, listTypeNull, hasCredentialsNull,
                                           fetchShareInfoFalse, impersonationIdNull);
    Assert.assertNotNull(systems, "getSystems returned null");
    Assert.assertFalse(systems.isEmpty(), "getSystems returned empty list");
    System.out.println("Total number of systems retrieved by testuser4: " + systems.size());
    for (TSystem system : systems)
    {
      System.out.println("Found item with id: " + system.getId() + " and name: " + system.getId());
      Assert.assertTrue(system.getId().equals(sys1Name) || system.getId().equalsIgnoreCase(sys2Name));
    }
    Assert.assertEquals(systems.size(), 2);

    // When retrieving systems as a service with oboUser = testuser4 only 2 should be returned.
    systems = svc.getSystems(rFilesSvcTestUser4, searchListNull, limitNone, orderByListNull, skipZero,
                             startAferEmpty, showDeletedFalse, listTypeNull, hasCredentialsNull, fetchShareInfoFalse,
                             impersonationIdNull);
    System.out.println("Total number of systems retrieved by Files svc calling with oboUser=testuser4: " + systems.size());
    Assert.assertNotNull(systems, "getSystems returned null");
    Assert.assertFalse(systems.isEmpty(), "getSystems returned empty list");
    for (TSystem system : systems)
    {
      System.out.println("Found item with id: " + system.getId() + " and name: " + system.getId());
      Assert.assertTrue(system.getId().equals(sys1Name) || system.getId().equalsIgnoreCase(sys2Name));
    }
    Assert.assertEquals(systems.size(), 2);
  }

  // Check enable/disable/delete/undelete as well as isEnabled
  // When resource deleted isEnabled should throw a NotFound exception
  @Test
  public void testEnableDisableDeleteUndelete() throws Exception
  {
    // Create the resource
    TSystem sys0 = systems[21];
    String sysId = sys0.getId();
    svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson);
    // Enabled should start off true, then become false and finally true again.
    TSystem tmpSys = svc.getSystem(rOwner1, sysId, null, false, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    Assert.assertTrue(tmpSys.isEnabled());
    Assert.assertTrue(svc.isEnabled(rOwner1, sysId));
    int changeCount = svc.disableSystem(rOwner1, sysId);
    Assert.assertEquals(changeCount, 1, "Change count incorrect when updating the system.");
    tmpSys = svc.getSystem(rOwner1, sysId, null, false, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    Assert.assertFalse(tmpSys.isEnabled());
    Assert.assertFalse(svc.isEnabled(rOwner1, sysId));
    changeCount = svc.enableSystem(rOwner1, sysId);
    Assert.assertEquals(changeCount, 1, "Change count incorrect when updating the system.");
    tmpSys = svc.getSystem(rOwner1, sysId, null, false, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    Assert.assertTrue(tmpSys.isEnabled());
    Assert.assertTrue(svc.isEnabled(rOwner1, sysId));

    // Deleted should start off false, then become true and finally false again.
    tmpSys = svc.getSystem(rOwner1, sysId, null, false, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    Assert.assertFalse(tmpSys.isDeleted());
    changeCount = svc.deleteSystem(rOwner1, sysId);
    Assert.assertEquals(changeCount, 1, "Change count incorrect when updating the system.");
    tmpSys = svc.getSystem(rOwner1, sysId, null, false, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    Assert.assertNull(tmpSys);
    changeCount = svc.undeleteSystem(rOwner1, sysId);
    Assert.assertEquals(changeCount, 1, "Change count incorrect when updating the system.");
    tmpSys = svc.getSystem(rOwner1, sysId, null, false, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    Assert.assertFalse(tmpSys.isDeleted());

    // When deleted isEnabled should throw NotFound exception
    svc.deleteSystem(rOwner1, sysId);
    boolean pass = false;
    try { svc.isEnabled(rOwner1, sysId); }
    catch (NotFoundException nfe)
    {
      pass = true;
    }
    Assert.assertTrue(pass);
  }

  @Test
  public void testDelete() throws Exception
  {
    // Create a system with no credentials
    TSystem sys0 = systems[5];
    svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson);
    // Delete the system
    int changeCount = svc.deleteSystem(rOwner1, sys0.getId());
    Assert.assertEquals(changeCount, 1, "Change count incorrect when deleting a system.");
    TSystem tmpSys = svc.getSystem(rOwner1, sys0.getId(), null, false, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    Assert.assertNull(tmpSys, "System without credentials not deleted. System name: " + sys0.getId());

    // Create a system with credentials for owner and another user
    sys0 = systems[23];
    sys0.setAuthnCredential(fakeCredNoLoginUserMapping);
    svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson);

    // Delete the system
    changeCount = svc.deleteSystem(rOwner1, sys0.getId());
    Assert.assertEquals(changeCount, 1, "Change count incorrect when deleting a system.");
    tmpSys = svc.getSystem(rOwner1, sys0.getId(), null, false, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    Assert.assertNull(tmpSys, "System with credentials not deleted. System name: " + sys0.getId());
  }

  @Test
  public void testSystemExists() throws Exception
  {
    // If system not there we should get false
    Assert.assertFalse(svc.checkForSystem(rOwner1, systems[6].getId()));
    // After creating system we should get true
    TSystem sys0 = systems[6];
    svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson);
    Assert.assertTrue(svc.checkForSystem(rOwner1, systems[6].getId()));
  }

  // Check that if systems already exists we get an IllegalStateException when attempting to create
  @Test(expectedExceptions = {IllegalStateException.class},  expectedExceptionsMessageRegExp = "^SYSLIB_SYS_EXISTS.*")
  public void testCreateSystemAlreadyExists() throws Exception
  {
    // Create the system
    TSystem sys0 = systems[8];
    svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson);
    Assert.assertTrue(svc.checkForSystem(rOwner1, sys0.getId()));
    // Now attempt to create again, should get IllegalStateException with msg SYSLIB_SYS_EXISTS
    svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson);
  }

  // Check that reserved names are honored.
  // Because of endpoints certain IDs should not be allowed: healthcheck, readycheck, search
  @Test
  public void testReservedNames() throws Exception
  {
    TSystem sys0 = systems[20];
    for (String id : TSystem.RESERVED_ID_SET)
    {
      System.out.println("Testing create fail for reserved ID: " + id);
      TSystem tmpSys = IntegrationUtils.makeMinimalSystem(sys0, id);
      System.out.println("  - Created in-memory system object with ID: " + tmpSys.getId());
      try
      {
        svc.createSystem(rOwner1, tmpSys, skipCredCheckTrue, rawDataEmptyJson);
        Assert.fail("System create call should have thrown an exception when using a reserved ID. Id: " + id);
      } catch (IllegalStateException e)
      {
        Assert.assertTrue(e.getMessage().contains("SYSLIB_CREATE_RESERVED"));
      }
    }
  }

  // Test various cases where create/update should get rejected due to invalid credential input
  //   - credential contains invalid private key - create sys
  //   - credential contains invalid private key - create cred
  //   - credential contains invalid private key - update sys
  //   - system has dynamic effectiveUserId and cred provided - create sys
  //   - system has dynamic effectiveUserId and cred provided - update sys
  @Test
  public void testSystemCreateUpdateBadCred() throws Exception
  {
    TSystem sys0 = systems[19];
    // Update effectiveUserId to be dynamic since some cases require it and others are not invalidated by it
    sys0.setEffectiveUserId(TSystem.APIUSERID_VAR);

    // Test create cases first since we will need to create a system to test the update cases
    // Test system create with dynamic effectiveUserId
    sys0.setAuthnCredential(credNoLoginUser);
    try
    {
      svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson);
      Assert.fail("System create call should have thrown an exception when effectiveUserId is dynamic");
    }
    catch (Exception e) { Assert.assertTrue(e.getMessage().contains("SYSLIB_CRED_DISALLOWED_INPUT")); }

    // Now create a system so we can test update cases
    sys0.setAuthnCredential(null);
    svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson);
    TSystem tmpSys = svc.getSystem(rOwner1, sys0.getId(), null, false, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);

    // Test system update with dynamic effectiveUserId
    tmpSys.setAuthnCredential(credNoLoginUser);
    tmpSys.setEffectiveUserId(TSystem.APIUSERID_VAR);
    try
    {
      svc.putSystem(rOwner1, tmpSys, skipCredCheckTrue, rawDataEmptyJson);
      Assert.fail("System create call should have thrown an exception when effectiveUserId is dynamic");
    }
    catch (Exception e) { Assert.assertTrue(e.getMessage().contains("SYSLIB_CRED_DISALLOWED_INPUT")); }
  }

  // Test that attempting to create a system with invalid attribute combinations fails
  // Note that these checks are in addition to other similar tests such as: testReservedNames, testInvalidPrivateSshKey
  // NOTE: Not all combinations are checked.
  // - If canExec is true then jobWorkingDir must be set and jobRuntimes must have at least one entry.
  // - If canRunBatch is true
  //     batchScheduler must be specified
  //     batchLogicalQueues must not be empty
  //     batchLogicalDefaultQueue must be set
  //     batchLogicalDefaultQueue must be in the list of queues
  //     If batchLogicalQueues has more than one item then batchDefaultLogicalQueue must be set
  //     batchDefaultLogicalQueue must be in the list of logical queues.
  // - If type is OBJECT_STORE then bucketName must be set, isExec must be false.
  // - If systemType is LINUX then rootDir is required.
  // - effectiveUserId is restricted.
  // - If effectiveUserId is dynamic then providing credentials is disallowed
  // - If credential is provided and contains ssh keys then validate them
  // - SchedulerProfile must exist
  // - envVariables contains a FIXED entry then value cannot be !tapis_not_set
  // - If canExec is false then dtnSystemId may not be set.
  @Test
  public void testCreateInvalidMiscFail()
  {
    TSystem sys0 = systems[24];
    // If canExec is true then jobWorkingDir must be set and jobRuntimes must have at least one entry.
    String tmpJobWorkingDir = sys0.getJobWorkingDir();
    sys0.setJobWorkingDir(null);
    boolean pass = false;
    try { svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson); }
    catch (Exception e)
    {
      Assert.assertTrue(e.getMessage().contains("SYSLIB_CANEXEC_NO_JOBWORKINGDIR_INPUT"));
      pass = true;
    }
    Assert.assertTrue(pass);
    // Reset in prep for continued checking
    sys0.setJobWorkingDir(tmpJobWorkingDir);
    pass = false;
    sys0.setJobRuntimes(null);
    try { svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson); }
    catch (Exception e)
    {
      Assert.assertTrue(e.getMessage().contains("SYSLIB_CANEXEC_NO_JOBRUNTIME_INPUT"));
      pass = true;
    }
    Assert.assertTrue(pass);
    // Reset in prep for continued checking
    sys0.setJobRuntimes(jobRuntimes1);

    // If canRunBatch is true
    //     batchScheduler must be specified
    pass = false;
    sys0.setBatchScheduler(null);
    try { svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson); }
    catch (Exception e)
    {
      Assert.assertTrue(e.getMessage().contains("SYSLIB_ISBATCH_NOSCHED"));
      pass = true;
    }
    Assert.assertTrue(pass);
    // Reset in prep for continued checking
    sys0.setBatchScheduler(batchScheduler1);

    // If systemType is LINUX then rootDir is required.
    pass = false;
    sys0.setRootDir(null);
    try { svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson); }
    catch (Exception e)
    {
      Assert.assertTrue(e.getMessage().contains("SYSLIB_NOROOTDIR"));
      pass = true;
    }
    Assert.assertTrue(pass);
    // Reset in prep for continued checking
    sys0.setRootDir(rootDir1);
    pass = false;
    sys0.setRootDir("");
    try { svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson); }
    catch (Exception e)
    {
      Assert.assertTrue(e.getMessage().contains("SYSLIB_NOROOTDIR"));
      pass = true;
    }
    Assert.assertTrue(pass);
    // Reset in prep for continued checking
    sys0.setRootDir(rootDir1);

    // SchedulerProfile must exist.
    pass = false;
    sys0.setBatchSchedulerProfile(noSuchSchedulerProfile);
    try { svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson); }
    catch (Exception e)
    {
      Assert.assertTrue(e.getMessage().contains("SYSLIB_PRF_NO_PROFILE"));
      pass = true;
    }
    Assert.assertTrue(pass);
    // Reset in prep for continued checking
    sys0.setBatchSchedulerProfile(batchSchedulerProfile1);

    // If envVariables contains a FIXED entry then value cannot be !tapis_not_set
    var tmpJobEnvVars = sys0.getJobEnvVariables();
    sys0.setJobEnvVariables(jobEnvVariablesReject);
    pass = false;
    try { svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson); }
    catch (Exception e)
    {
      Assert.assertTrue(e.getMessage().contains("SYSLIB_ENV_VAR_FIXED_UNSET"));
      pass = true;
    }
    Assert.assertTrue(pass);
    // Reset in prep for continued checking
    sys0.setJobEnvVariables(tmpJobEnvVars);

    // If canExec is false then dtnSystemId may not be set
    pass = false;
    // A minimal system has canExec=false
    TSystem sTest = makeMinimalSystem(sys0, null);
    sTest.setDtnSystemId(dtnSystemId1);
    try { svc.createSystem(rOwner1, sTest, skipCredCheckTrue, rawDataEmptyJson); }
    catch (Exception e)
    {
      Assert.assertTrue(e.getMessage().contains("SYSLIB_DTN_CANEXEC_FALSE"));
      pass = true;
    }
    Assert.assertTrue(pass);
    // Reset in prep for continued checking
    pass = false;

    // --- test rejection of action when login user is provided for a system with a static
    // --- effective user ID already.
    pass = false;
    // A minimal system has canExec=false
    TSystem logEffTestSys = makeMinimalSystem(sys0, null);
    logEffTestSys.setEffectiveUserId("testuser3");
    logEffTestSys.setAuthnCredential(fakeCred);
    try { svc.createSystem(rOwner1, logEffTestSys, skipCredCheckTrue, rawDataEmptyJson); }
    catch (Exception e)
    {
      Assert.assertTrue(e instanceof IllegalArgumentException);
      Assert.assertTrue(e.getMessage().contains("SYSLIB_CRED_INVALID_LOGINUSER"));
      pass = true;
    }
    Assert.assertTrue(pass);
    // Reset in prep for continued checking
    pass = false;

  }

  // Test restrictions on creating a system that uses HOST_EVAL in rootDir
  //  - System must be of type LINUX
  //  - effectiveUserId must be static
  //  - Credentials must be provided
  //  - HOST_EVAL must be first element in path
  //  - HOST_EVAL must appear only once - case 1 - starts with HOST_EVAL
  //  - HOST_EVAL must appear only once - case 2 - does not start with HOST_EVAL
  //  - Invalid syntax - missing parenthesis
  @Test
  public void testCreateInvalidHostEvalRootDir()
  {
    TSystem sys0 = systems[24];
    // Set up the system definition such that it looks like it could have valid credentials.
    sys0.setDefaultAuthnMethod(AuthnMethod.PASSWORD);
    sys0.setAuthnCredential(fakeCredNoLoginUserMapping);
    // Save off the original rootDir, cred and effUser. Used to reset test conditions
    String origRootDir = sys0.getRootDir();
    String origEffUser = sys0.getEffectiveUserId();
    Credential origCred = sys0.getAuthnCredential();
    // Define valid and invalid root directories involving HOST_EVAL
    String validRootDir = "HOST_EVAL($SCRATCH)/a/b/c";
    String invalidRootDir1 = "/a/b/c/HOST_EVAL($SCRATCH)";
    String invalidRootDir2 = "HOST_EVAL($SCRATCH)/a/b/HOST_EVAL($USER)/c";
    String invalidRootDir3 = "/a/b/HOST_EVAL($SCRATCH)/a/b/HOST_EVAL($USER)/c";
    String invalidRootDir4 = "HOST_EVAL($SCRATCH/a/b";
    String invalidRootDir5 = "HOST_EVAL()/a/b";
    String invalidRootDir6 = "HOST_EVAL($0SCRATCH)/a/b";
    String invalidRootDir7 = "HOST_EVAL($MISSING_PAREN/a/b";

    // Check cases where HOST_EVAL in rootDir is valid but other conditions are not met
    sys0.setRootDir(validRootDir);

    // Test that system type must be linux
    boolean pass = false;
    String tmpRootDir = s3System2.getRootDir();
    s3System2.setRootDir(validRootDir);
    try { svc.createSystem(rOwner1, s3System2, skipCredCheckTrue, rawDataEmptyJson); }
    catch (Exception e)
    {
      // Check that error message contains expected strings
      Assert.assertTrue(e.getMessage().contains("SYSLIB_ROOT_HOST_EVAL_SYSTYPE"));
      pass = true;
    }
    Assert.assertTrue(pass);
    // Reset in prep for continued checking
    s3System1.setRootDir(tmpRootDir);
    pass = false;

    // Check that effectiveUserId cannot be dynamic
    sys0.setEffectiveUserId(TSystem.APIUSERID_VAR);
    sys0.setAuthnCredential(null); // Must set cred to null, or we never get to rootDir validation code
    try { svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson); }
    catch (Exception e)
    {
      // Check that error message contains expected strings
      Assert.assertTrue(e.getMessage().contains("SYSLIB_ROOT_HOST_EVAL_EFFUSR"));
      pass = true;
    }
    Assert.assertTrue(pass);
    sys0.setEffectiveUserId(origEffUser);
    sys0.setAuthnCredential(origCred);
    pass = false;

    // Check that credentials must be set
    sys0.setAuthnCredential(null);
    try { svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson); }
    catch (Exception e)
    {
      // Check that error message contains expected strings
      Assert.assertTrue(e.getMessage().contains("SYSLIB_ROOT_HOST_EVAL_CREDS"));
      pass = true;
    }
    Assert.assertTrue(pass);
    sys0.setAuthnCredential(origCred);
    pass = false;

    // Check that HOST_EVAL must be at start
    sys0.setRootDir(invalidRootDir1);
    try { svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson); }
    catch (Exception e)
    {
      // Check that error message contains expected strings
      Assert.assertTrue(e.getMessage().contains("SYSLIB_ROOT_HOST_EVAL_ERR"));
      pass = true;
    }
    Assert.assertTrue(pass);
    sys0.setRootDir(origRootDir);
    pass = false;

    // Check that HOST_EVAL must appear only once - case 1 - starts with HOST_EVAL
    sys0.setRootDir(invalidRootDir2);
    try { svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson); }
    catch (Exception e)
    {
      // Check that error message contains expected strings
      Assert.assertTrue(e.getMessage().contains("SYSLIB_ROOT_HOST_EVAL_MULTIPLE"));
      pass = true;
    }
    Assert.assertTrue(pass);
    sys0.setRootDir(origRootDir);
    pass = false;

    // Check that HOST_EVAL must appear only once - case 2 - does not start with HOST_EVAL
    sys0.setRootDir(invalidRootDir3);
    try { svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson); }
    catch (Exception e)
    {
      // Check that error message contains expected strings
      Assert.assertTrue(e.getMessage().contains("SYSLIB_ROOT_HOST_EVAL_MULTIPLE"));
      pass = true;
    }
    Assert.assertTrue(pass);
    sys0.setRootDir(origRootDir);
    pass = false;

    // Check that validation catches a missing parenthesis
    sys0.setRootDir(invalidRootDir4);
    try { svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson); }
    catch (Exception e)
    {
      // Check that error message contains expected strings
      Assert.assertTrue(e.getMessage().contains("SYSLIB_HOST_EVAL_NO_MATCHES"));
      pass = true;
    }
    Assert.assertTrue(pass);
    sys0.setRootDir(origRootDir);
    pass = false;

    // Check that validation catches a missing env var name
    sys0.setRootDir(invalidRootDir5);
    try { svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson); }
    catch (Exception e)
    {
      // Check that error message contains expected strings
      Assert.assertTrue(e.getMessage().contains("SYSLIB_HOST_EVAL_NO_ENV_VAR"));
      pass = true;
    }
    Assert.assertTrue(pass);
    sys0.setRootDir(origRootDir);
    pass = false;

    // Check that validation catches an invalid env var name
    sys0.setRootDir(invalidRootDir6);
    try { svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson); }
    catch (Exception e)
    {
      // Check that error message contains expected strings
      Assert.assertTrue(e.getMessage().contains("SYSLIB_HOST_EVAL_INVALID_ENV_VAR"));
      pass = true;
    }
    Assert.assertTrue(pass);
    sys0.setRootDir(origRootDir);
    pass = false;

    // Check that validation catches a missing closing paren
    sys0.setRootDir(invalidRootDir7);
    try { svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson); }
    catch (Exception e)
    {
      // Check that error message contains expected strings
      Assert.assertTrue(e.getMessage().contains("SYSLIB_HOST_EVAL_NO_MATCHES"));
      pass = true;
    }
    Assert.assertTrue(pass);
    sys0.setRootDir(origRootDir);
    pass = false;
  }

  // Test that attempting to create a system with control characters in attributes
  @Test
  public void testCreateInvalidControlCharactersFail()
  {
    TSystem sys0 = systems[24];
    // If bucketName has a control char then create should fail.
    String tmpStr = sys0.getBucketName();
    sys0.setBucketName(stringWithCtrlChar);
    boolean pass = false;
    try { svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson); }
    catch (Exception e)
    {
      // Check that error message contains expected strings
      Assert.assertTrue(e.getMessage().contains("SYSLIB_CTL_CHR_ATTR"));
      Assert.assertTrue(e.getMessage().contains("Attribute Name: bucketName"));
      pass = true;
    }
    Assert.assertTrue(pass);
    // Reset in prep for continued checking
    sys0.setBucketName(tmpStr);
    pass = false;

    // Do similar checks for a tag
    sys0.setTags(tagsWithCtrlChar);
    try { svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson); }
    catch (Exception e)
    {
      // Check that error message contains expected strings
      Assert.assertTrue(e.getMessage().contains("SYSLIB_CTL_CHR_ATTR"));
      Assert.assertTrue(e.getMessage().contains("Attribute Name: tags"));
      pass = true;
    }
    Assert.assertTrue(pass);
    sys0.setTags(tags1);
    pass = false;
  }

  // Test creating, reading and deleting user permissions for a system
  @Test
  public void testUserPerms() throws Exception
  {
    // Create a system
    TSystem sys0 = systems[9];
    svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson);

    // Owner should be able to grant/revoke for themselves in preparation for changeSystemOwner.
    svc.grantUserPermissions(rOwner1, sys0.getId(), owner1, testPermsREADMODIFY, rawDataEmptyJson);
    Set<Permission> userPerms = svc.getUserPermissions(rOwner1, sys0.getId(), owner1);
    Assert.assertNotNull(userPerms, "Null returned when retrieving perms.");
    Assert.assertEquals(userPerms.size(), testPermsREADMODIFY.size(), "Incorrect number of perms returned.");
    for (Permission perm: testPermsREADMODIFY) { if (!userPerms.contains(perm)) Assert.fail("User perms should contain permission: " + perm.name()); }
    svc.revokeUserPermissions(rOwner1, sys0.getId(), owner1, testPermsREADMODIFY, rawDataEmptyJson);
    int changeCount = svc.revokeUserPermissions(rOwner1, sys0.getId(), owner1, testPermsREADMODIFY, rawDataEmptyJson);
    Assert.assertEquals(changeCount, 2, "Change count incorrect when revoking permissions.");
    userPerms = svc.getUserPermissions(rOwner1, sys0.getId(), owner1);
    for (Permission perm: testPermsREADMODIFY) { if (userPerms.contains(perm)) Assert.fail("User perms should not contain permission: " + perm.name()); }

    // Create non-owner user perms for the system
    svc.grantUserPermissions(rOwner1, sys0.getId(), testUser3, testPermsREADMODIFY, rawDataEmptyJson);
    // Get the system perms for the user and make sure permissions are there
    userPerms = svc.getUserPermissions(rOwner1, sys0.getId(), testUser3);
    Assert.assertNotNull(userPerms, "Null returned when retrieving perms.");
    Assert.assertEquals(userPerms.size(), testPermsREADMODIFY.size(), "Incorrect number of perms returned.");
    for (Permission perm: testPermsREADMODIFY) { if (!userPerms.contains(perm)) Assert.fail("User perms should contain permission: " + perm.name()); }
    // Remove perms for the user. Should return a change count of 2
    changeCount = svc.revokeUserPermissions(rOwner1, sys0.getId(), testUser3, testPermsREADMODIFY, rawDataEmptyJson);
    Assert.assertEquals(changeCount, 2, "Change count incorrect when revoking permissions.");
    // Get the system perms for the user and make sure permissions are gone.
    userPerms = svc.getUserPermissions(rOwner1, sys0.getId(), testUser3);
    for (Permission perm: testPermsREADMODIFY) { if (userPerms.contains(perm)) Assert.fail("User perms should not contain permission: " + perm.name()); }

    // Give testuser3 back some perms, so we can test revokePerms auth when user is not the owner and is target user
    svc.grantUserPermissions(rOwner1, sys0.getId(), testUser3, testPermsREADMODIFY, rawDataEmptyJson);

    // Have testuser3 remove their own perms. Should return a change count of 2
    changeCount = svc.revokeUserPermissions(rTestUser3, sys0.getId(), testUser3, testPermsREADMODIFY, rawDataEmptyJson);
    Assert.assertEquals(changeCount, 2, "Change count incorrect when revoking permissions as user - not owner.");
    // Get the system perms for the user and make sure permissions are gone.
    userPerms = svc.getUserPermissions(rOwner1, sys0.getId(), testUser3);
    for (Permission perm: testPermsREADMODIFY) { if (userPerms.contains(perm)) Assert.fail("User perms should not contain permission: " + perm.name()); }

    // Give testuser3 back some perms, so we can test revokePerms auth when user is not the owner and is not target user
    svc.grantUserPermissions(rOwner1, sys0.getId(), testUser3, testPermsREADMODIFY, rawDataEmptyJson);
    try {
      svc.revokeUserPermissions(rTestUser2, sys0.getId(), testUser3, testPermsREADMODIFY, rawDataEmptyJson);
      Assert.fail("Update of perms by non-owner user who is not target user should have thrown an exception");
    } catch (Exception e) {
      Assert.assertTrue(e.getMessage().contains("SYSLIB_UNAUTH"));
    }
  }

  // Test creating, reading and deleting user credentials for a system
  // DATA - System ID TestSys_Svc_011 - owned by "owner1",
  //        starts dynamic effUser, switches to static, then back to dynamic.
  // ======================================================================================================
  // Credentials created along the way, although sometimes they are deleted or loginUserMapping is changed:
  // ---------    ---------------- ------------- --------  --------------
  // TapisUser    loginUserMapping hostLoginUser isStatic  Credentials
  // ---------    ---------------- ------------- --------  --------------
  // owner1        <none>          testUser5Lnx  true      password
  // owner1        <none>          owner1        false     password, pki_keys
  // testuser3     <none>          testuser3     false     password, pki_keys
  // testuser4     testUser4Lnx    testUser4Lnx  false     password
  // testuser5     testUser5Lnx    testUser5Lnx  false     password
  //
  // Also test support for dynamic attribute hasCredentials.
  //   - Check credInfo records.
  // Initial system is dynamic, effectiveUserId = ${apiUserId}
  //   - Test 1 - create and get cred as owner1, testuser3
  //             - create and get should always use Tapis user (owner1, testuser3) in method arguments
  // Also test loginUser mapping functionality.
  //   - Test 2 - basic loginUser mapping with dynamic TSystem. Create and get cred as owner1, testuser3, testuser4
  // Test switching system from dynamic to static
  //   - Test 3 - patch system to have static effectiveUserId = "testuser5LinuxUser", get cred as owner1, testuser3
  //            - create and get should use static user in method arguments
  // Test switching system back from static to dynamic
  //   - Test 4 - patch system to revert to dynamic effectiveUserId = ${apiUserId}, get cred as owner1, testuser3, testuser4
  //            - create and get should always use Tapis user (owner1, testuser3, testuser4) in method arguments
  @Test
  public void testUserCredentials() throws Exception
  {
    SystemOperation op = SystemOperation.removeCred;
    PatchSystem patchSystem;
    // Create dynamic system with effUsr = apiUserId
    TSystem sys0 = systems[10];
    String sysId = sys0.getId();
    String sysOwner = sys0.getOwner();
    sys0.setEffectiveUserId(TSystem.APIUSERID_VAR); // "${apiUserId}"
    boolean isStatic = false;
    // Create the system
    TSystem tmpSys = svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson);
    // Make sure credInfo record created for owner, not $apiUser. Bug at one point, make sure bug is not back.
    CredentialInfo credInfo = dao.getCredInfo(tenantName, sysId, sysOwner, isStatic);
    Assert.assertNotNull(credInfo, "No CredInfo initial record");
    Assert.assertEquals(credInfo.getHostLoginUser(), sysOwner);
    Assert.assertFalse(credInfo.hasCredentials(), "hasCredentials should be false");

    // As a precaution, clean up credentials. These may be left over from previous tests.
    credUtils.deleteCredentialForUser(rOwner1, tmpSys, owner1, op);
    credUtils.deleteCredentialForUser(rOwner1, tmpSys, testUser3, op);
    credUtils.deleteCredentialForUser(rOwner1, tmpSys, testUser4, op);
    credUtils.deleteCredentialForUser(rOwner1, tmpSys, testUser5, op);
    credUtils.deleteCredentialForUser(rOwner1, tmpSys, testUser4LinuxUser, op);
    credUtils.deleteCredentialForUser(rOwner1, tmpSys, testUser5LinuxUser, op);

    // We will be updating credentials for testUser3, testUser5 so allow them READ access to system.
    svc.grantUserPermissions(rOwner1, sysId, testUser3, testPermsREAD, rawDataEmptyJson);
    svc.grantUserPermissions(rOwner1, sysId, testUser5, testPermsREAD, rawDataEmptyJson);

    // Test hasCredentials - no credentials yet, so should be false
    tmpSys = svc.getSystem(rFilesSvcOwner1, sysId, AuthnMethod.PASSWORD, false, getCredsTrue, null, sharedCtxNull,
                           resourceTenantNull, fetchShareInfoFalse);
    Assert.assertFalse(tmpSys.hasCredentials(), "hasCredentials should be false");
    tmpSys = svc.getSystem(rFilesSvcOwner1, sysId, AuthnMethod.PKI_KEYS, false, getCredsTrue, null, sharedCtxNull,
                           resourceTenantNull, fetchShareInfoFalse);
    Assert.assertFalse(tmpSys.hasCredentials(), "hasCredentials should be false");

    // Make the separate calls required to store credentials for each user.
    // In this case for owner1, testUser3, testUser5
    // These should all go under the dynamic secret path in SK
    // After each one is created we should have a CredInfo record, so check for that
    // Cred 1 - for user owner1 with no loginUser mapping
    svcCred.createUserCredential(rOwner1, sysId, owner1, reqCreateCredFakeNoLoginUser, createTmsKeysFalse, skipCredCheckTrue, rawDataEmptyJson);
    credInfo = dao.getCredInfo(tenantName, sysId, owner1, isStatic);
    IntegrationUtils.verifyCredInfo(credInfo, tenantName, sysId, owner1, isStatic, reqCreateCredFakeNoLoginUser.getLoginUser(),
                                    owner1, CredentialInfo.SyncStatus.COMPLETED);
    List<CredentialInfo> ciList = dao.getCredInfoRecordsForSystem(tenantName, sysId);
    Assert.assertNotNull(ciList);
    Assert.assertEquals(ciList.size(), 1);
    // Cred 2 - for user testUser3 with no loginUser mapping
    svcCred.createUserCredential(rOwner1, sysId, testUser3, reqCreateCred3NoLoginUser, createTmsKeysFalse, skipCredCheckTrue, rawDataEmptyJson);
    credInfo = dao.getCredInfo(tenantName, sysId, testUser3, isStatic);
    IntegrationUtils.verifyCredInfo(credInfo, tenantName, sysId, testUser3, isStatic, reqCreateCred3NoLoginUser.getLoginUser(),
                                    testUser3, CredentialInfo.SyncStatus.COMPLETED);
    ciList = dao.getCredInfoRecordsForSystem(tenantName, sysId);
    Assert.assertNotNull(ciList);
    Assert.assertEquals(ciList.size(), 2);
    // Cred 3 - for user testUser5 with no loginUser mapping
    svcCred.createUserCredential(rOwner1, sysId, testUser5, cred5A_NoLoginUser, createTmsKeysFalse, skipCredCheckTrue, rawDataEmptyJson);
    credInfo = dao.getCredInfo(tenantName, sysId, testUser5, isStatic);
    IntegrationUtils.verifyCredInfo(credInfo, tenantName, sysId, testUser5, isStatic, cred5A_NoLoginUser.getLoginUser(),
                                    testUser5, CredentialInfo.SyncStatus.COMPLETED);
    ciList = dao.getCredInfoRecordsForSystem(tenantName, sysId);
    Assert.assertNotNull(ciList);
    Assert.assertEquals(ciList.size(), 3);
    int ciTotalCount = dao.getCredInfoTotalCount();
    Assert.assertTrue((ciTotalCount >= 3));

    // ------------------------------------------------------
    // Test that hasCredential attribute is set as expected
    // ------------------------------------------------------
    // For owner1 all credentials filled in, should be true
    tmpSys = svc.getSystem(rFilesSvcOwner1, sysId, AuthnMethod.PASSWORD, false, getCredsFalse, null, sharedCtxNull,
                           resourceTenantNull, fetchShareInfoFalse);
    Assert.assertTrue(tmpSys.hasCredentials(), "hasCredentials should be true");

    // For testuser5, although password set, defaultAuthn is PKI, so hasCreds should be false no matter what we ask for.
    tmpSys = svc.getSystem(rFilesSvcOwner1, sysId, AuthnMethod.PASSWORD, false, getCredsFalse, testUser5, sharedCtxNull,
                           resourceTenantNull, fetchShareInfoFalse);
    Assert.assertFalse(tmpSys.hasCredentials(), "hasCredentials should be false");
    tmpSys = svc.getSystem(rFilesSvcOwner1, sysId, AuthnMethod.PKI_KEYS, false, getCredsFalse, testUser5, sharedCtxNull,
                           resourceTenantNull, fetchShareInfoFalse);
    Assert.assertFalse(tmpSys.hasCredentials(), "hasCredentials should be false");

    // For testuser3 should be true
    tmpSys = svc.getSystem(rFilesSvcOwner1, sysId, null, false, getCredsFalse, testUser3, sharedCtxNull,
                           resourceTenantNull, fetchShareInfoFalse);
    Assert.assertTrue(tmpSys.hasCredentials(), "hasCredentials should be true");

    // Use PATCH to change defaultAuthnMethod temporarily and confirm that hasCredentials changes as expected.
    patchSystem = new PatchSystem(null, null, null, AuthnMethod.TMS_KEYS, null, null, null, null, null, null, null,
                              null, null, null, null, null, null, null, null, null, null, null, null, null, null, null);
    svc.patchSystem(rOwner1, sysId, patchSystem, rawDataEmptyJson);
    tmpSys = svc.getSystem(rFilesSvcOwner1, sysId, null, false, getCredsFalse, testUser3, sharedCtxNull,
                           resourceTenantNull, fetchShareInfoFalse);
    Assert.assertFalse(tmpSys.hasCredentials(), "hasCredentials should be false");
    // Revert the defaultAuthnMethod
    patchSystem = new PatchSystem(null, null, null, AuthnMethod.PKI_KEYS, null, null, null, null, null, null, null,
          null, null, null, null, null, null, null, null, null, null, null, null, null, null, null);
    svc.patchSystem(rOwner1, sysId, patchSystem, rawDataEmptyJson);
    tmpSys = svc.getSystem(rFilesSvcOwner1, sysId, null, false, getCredsFalse, testUser3, sharedCtxNull,
                           resourceTenantNull, fetchShareInfoFalse);
    Assert.assertTrue(tmpSys.hasCredentials(), "hasCredentials should be true");

    // Use PUT to change defaultAuthnMethod temporarily and confirm that hasCredentials changes as expected.
    TSystem putSystem = svc.getSystem(rFilesSvcOwner1, sysId, null, false, getCredsFalse, testUser3, sharedCtxNull,
                                      resourceTenantNull, fetchShareInfoFalse);
    putSystem.setDefaultAuthnMethod(AuthnMethod.TMS_KEYS);
    svc.putSystem(rOwner1, putSystem, skipCredCheckTrue, rawDataEmptyJson);
    tmpSys = svc.getSystem(rFilesSvcOwner1, sysId, null, false, getCredsFalse, testUser3, sharedCtxNull,
                           resourceTenantNull, fetchShareInfoFalse);
    Assert.assertFalse(tmpSys.hasCredentials(), "hasCredentials should be false");
    // Revert the defaultAuthnMethod
    putSystem = svc.getSystem(rFilesSvcOwner1, sysId, null, false, getCredsFalse, testUser3, sharedCtxNull,
                              resourceTenantNull, fetchShareInfoFalse);
    putSystem.setDefaultAuthnMethod(AuthnMethod.PKI_KEYS);
    svc.putSystem(rOwner1, putSystem, skipCredCheckTrue, rawDataEmptyJson);
    tmpSys = svc.getSystem(rFilesSvcOwner1, sysId, null, false, getCredsFalse, testUser3, sharedCtxNull,
                           resourceTenantNull, fetchShareInfoFalse);
    Assert.assertTrue(tmpSys.hasCredentials(), "hasCredentials should be true");

    // ------------------------
    // Test 1 - basic cred retrieve/delete for owner1, testuser3
    //         - fetch creds for specific authnMethod=PASSWORD
    // -------------------------
    // Get system as owner using files service, should get cred for owner
    tmpSys = svc.getSystem(rFilesSvcOwner1, sysId, AuthnMethod.PASSWORD, false, getCredsTrue, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    checkCredPasswordAndEffectiveUser(tmpSys, reqCreateCredFakeNoLoginUser.getPassword(), owner1, owner1);

    // Get system as testUser3 using files service and should get cred for testUser3
    tmpSys = svc.getSystem(rFilesSvcTestUser3, sysId, AuthnMethod.PASSWORD, false, getCredsTrue, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    checkCredPasswordAndEffectiveUser(tmpSys, reqCreateCred3NoLoginUser.getPassword(), testUser3, testUser3);

    // Get credentials for testUser3 and validate
    // Use files service AuthenticatedUser since only certain services can retrieve the cred.
    Credential cred0 = svcCred.getUserCredential(rFilesSvcOwner1, sysId, testUser3, AuthnMethod.PASSWORD);
    // Verify credentials
    Assert.assertNotNull(cred0, "AuthnCredential should not be null for user: " + testUser3);
    Assert.assertEquals(cred0.getPassword(), reqCreateCred3NoLoginUser.getPassword());
    cred0 = svcCred.getUserCredential(rFilesSvcOwner1, sysId, testUser3, AuthnMethod.PKI_KEYS);
    Assert.assertNotNull(cred0, "AuthnCredential should not be null for user: " + testUser3);
    Assert.assertEquals(cred0.getAuthnMethod(), AuthnMethod.PKI_KEYS);
    Assert.assertEquals(cred0.getPublicKey(), reqCreateCred3NoLoginUser.getPublicKey());
    Assert.assertEquals(cred0.getPrivateKey(), reqCreateCred3NoLoginUser.getPrivateKey());
    cred0 = svcCred.getUserCredential(rFilesSvcOwner1, sysId, testUser3, AuthnMethod.ACCESS_KEY);
    Assert.assertNotNull(cred0, "AuthnCredential should not be null for user: " + testUser3);
    Assert.assertEquals(cred0.getAuthnMethod(), AuthnMethod.ACCESS_KEY);
    Assert.assertEquals(cred0.getAccessKey(), reqCreateCred3NoLoginUser.getAccessKey());
    Assert.assertEquals(cred0.getAccessSecret(), reqCreateCred3NoLoginUser.getAccessSecret());

    // Delete 2 credentials and verify they were destroyed
    // Delete credential for system owner (NOTE: credInfo record should NOT be removed.)
    int changeCount = svcCred.deleteUserCredential(rOwner1, sysId, owner1);
    Assert.assertEquals(changeCount, 1, "Change count incorrect when removing credential for user: " + owner1);
    changeCount = svcCred.deleteUserCredential(rOwner1, sysId, testUser3);
    Assert.assertEquals(changeCount, 1, "Change count incorrect when removing credential for user: " + testUser3);
    cred0 = svcCred.getUserCredential(rFilesSvcOwner1, sysId, owner1, AuthnMethod.PASSWORD);
    Assert.assertNull(cred0, "Credential not deleted. System name: " + sysId + " User name: " + owner1);
    cred0 = svcCred.getUserCredential(rFilesSvcOwner1, sysId, testUser3, AuthnMethod.PASSWORD);
    Assert.assertNull(cred0, "Credential not deleted. System name: " + sysId + " User name: " + testUser3);
    // Attempt to delete again, should return 0 for change count
    changeCount = svcCred.deleteUserCredential(rOwner1, sysId, testUser3);
    Assert.assertEquals(changeCount, 0, "Change count incorrect when removing a credential already removed.");

    // Verify CredInfo records are as expected.
    // Dynamic record for owner should be gone.
    credInfo = dao.getCredInfo(tenantName, sysId, owner1, isStatic);
    Assert.assertNotNull(credInfo, "CredentialInfo for owner was deleted. System name: " + sysId + " User name: " + owner1);
    Assert.assertFalse(credInfo.hasCredentials(), "hasCredentials should be false");
    // Record for testUser3 should remain
    credInfo = dao.getCredInfo(tenantName, sysId, testUser3, isStatic);
    Assert.assertNull(credInfo, "CredentialInfo for static test user was not deleted. System name: " + sysId + " User name: " + testUser3);

    // Update cred to set just ACCESS_KEY and test
    // This should go under the dynamic secret path in SK
    svcCred.createUserCredential(rOwner1, sysId, testUser3, reqCreateCred3NoLoginUserAccessAuthn, createTmsKeysFalse, skipCredCheckTrue, rawDataEmptyJson);
    cred0 = svcCred.getUserCredential(rFilesSvcOwner1, sysId, testUser3, AuthnMethod.ACCESS_KEY);
    Assert.assertEquals(cred0.getAccessKey(), reqCreateCred3NoLoginUserAccessAuthn.getAccessKey());
    Assert.assertEquals(cred0.getAccessSecret(), reqCreateCred3NoLoginUserAccessAuthn.getAccessSecret());
    // Attempt to retrieve secret that has not been set
    cred0 = svcCred.getUserCredential(rFilesSvcOwner1, sysId, testUser3, AuthnMethod.PKI_KEYS);
    Assert.assertNull(cred0, "Credential was non-null for missing secret. System name: " + sysId + " User name: " + testUser3);
    // Delete credentials and verify they were destroyed
    changeCount = svcCred.deleteUserCredential(rOwner1, sysId, testUser3);
    Assert.assertEquals(changeCount, 1, "Change count incorrect when removing a credential.");
    cred0 = svcCred.getUserCredential(rFilesSvcOwner1, sysId, testUser3, AuthnMethod.ACCESS_KEY);
    Assert.assertNull(cred0, "Credential not deleted. System name: " + sysId + " User name: " + testUser3);

    // ============================================
    // Tests for tapis user to loginUser mapping.
    // ============================================
    // ------------------------
    // Test 2 - basic loginUser mapping with dynamic TSystem. Create and get cred for testuser3, testuser4
    // -------------------------
    // Create a credential for Tapis user testUser4 with a loginUser so that a mapping should be created.
    // owner should be permitted to update their own credential
    // This should go under the dynamic secret path in SK
    svcCred.createUserCredential(rOwner1, sysId, testUser4, reqCreateCred4LoginUser, createTmsKeysFalse, skipCredCheckTrue, rawDataEmptyJson);
    // Give testUser4 READ access to the system. Normally this would be done through sharing and call would
    // be made with impersonationId set to the system owner but here we are testing loginUser mapping, not impersonation.
    svc.grantUserPermissions(rOwner1, sysId, testUser4, testPermsREAD, rawDataEmptyJson);

    // Now when fetching System as Files with oboUser=testUser4 and impersonationId=null
    //   we should find effectiveUserId=testUser4LinuxUser and password=fakePassword4
    tmpSys = svc.getSystem(rFilesSvcTestUser4, sysId, AuthnMethod.PASSWORD, requireExecPermFalse, getCredsTrue,
                           impersonationIdNull, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    checkCredPasswordAndEffectiveUser(tmpSys, reqCreateCred4LoginUser.getPassword(), testUser4, testUser4LinuxUser);

    // When Files gets as system as itself using impersonationId=testuser4 and resourceTenant=dev
    //   we should get back the mapped login user, i.e. effectiveUserId=testUser4LinuxUser and password=fakePassword4
    tmpSys = svc.getSystem(rFilesSvcAsFiles, sysId, AuthnMethod.PASSWORD, requireExecPermFalse, getCredsTrue,
                           testUser4, sharedCtxNull, tenantName, fetchShareInfoFalse);
    checkCredPasswordAndEffectiveUser(tmpSys, reqCreateCred4LoginUser.getPassword(), testUser4, testUser4LinuxUser);

    // when fetching System as Files with oboUser=testUser3 and impersonationId=testUser4
    //   we should also find effectiveUserId=testUser4LinuxUser and password=fakePassword4
    tmpSys = svc.getSystem(rFilesSvcTestUser3, sysId, AuthnMethod.PASSWORD, requireExecPermFalse, getCredsTrue,
                           testUser4, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    checkCredPasswordAndEffectiveUser(tmpSys, reqCreateCred4LoginUser.getPassword(), testUser4, testUser4LinuxUser);

    // ------------------------
    // Test 3: patch system to have static effectiveUserId = "testuser5LinuxUser", get cred
    // -------------------------
    // Patch the system to update the effectiveUserId
    String rawDataPatch = "{\"effectiveUserId\": \"testuser5LinuxUser\"}";
    patchSystem = new PatchSystem(null, null, testUser5LinuxUser, null, null, null, null, null, null,
                              null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null);
    svc.patchSystem(rOwner1, sysId, patchSystem, rawDataPatch);
    // Retrieve with resolve of effUser, effUser should be static value
    tmpSys = svc.getSystem(rOwner1, sysId, null, false, getCredsFalse, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    Assert.assertEquals(tmpSys.getEffectiveUserId(), testUser5LinuxUser);
    // We should have a credInfo record for the static case, hasCreds = false
    credInfo = dao.getCredInfo(tenantName, sysId, owner1, true);
    Assert.assertNotNull(credInfo, "Missing credInfo record for static effUser.");
    Assert.assertFalse(credInfo.hasCredentials(), "CredInfo.hasCredentials should be false.");

    // Register cred for static case so then hasPassword should be true.
    svcCred.createUserCredential(rOwner1, sysId, testUser5LinuxUser, cred5NoLoginLinuxUser, createTmsKeysFalse, skipCredCheckTrue, rawDataEmptyJson);
    credInfo = dao.getCredInfo(tenantName, sysId, owner1, true);
    Assert.assertNotNull(credInfo, "Missing credInfo record for static effUser.");
    Assert.assertTrue(credInfo.hasPassword(), "CredInfo.hasPassword should be true.");

    // Get cred and verify for testUser5LinuxUser
    cred0 = svcCred.getUserCredential(rFilesSvcOwner1, sysId, testUser5LinuxUser, AuthnMethod.PASSWORD);
    Assert.assertNotNull(cred0, "AuthnCredential should not be null for user: " + testUser5LinuxUser);
    Assert.assertEquals(cred0.getPassword(), cred5NoLoginLinuxUser.getPassword());

    // Get sys as owner and check cred. Since it is static should always get back cred for testUser5LinuxUser
    tmpSys = svc.getSystem(rFilesSvcOwner1, sysId, AuthnMethod.PASSWORD, false, getCredsTrue, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    checkCredPasswordAndEffectiveUser(tmpSys, cred5NoLoginLinuxUser.getPassword(), owner1, testUser5LinuxUser);

    // Get as testUser3 and check cred. Since it is static should always get back cred for testUser5
    tmpSys = svc.getSystem(rFilesSvcTestUser3, sysId, AuthnMethod.PASSWORD, false, getCredsTrue, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    checkCredPasswordAndEffectiveUser(tmpSys, cred5NoLoginLinuxUser.getPassword(), testUser3, testUser5LinuxUser);

    // Before we switch back to dynamic, test that for a static effUser we are not allowed to pass in a loginUserMapping
    boolean passed = false;
    try
    {
      svcCred.createUserCredential(rOwner1, sysId, testUser5LinuxUser, cred5B_LoginUser, createTmsKeysFalse, skipCredCheckTrue, rawDataEmptyJson);
    }
    catch (IllegalArgumentException e)
    {
      String msg = e.getMessage();
      passed = msg.contains("SYSLIB_CRED_INVALID_LOGINUSER");
    }
    Assert.assertTrue(passed, "Expected credential creation to be rejected");

    // Before switch back to dynamic, test that for a static effUser attempting to delete a credential
    // for a different static user is rejected.
    passed = false;
    try
    {
      svcCred.deleteUserCredential(rOwner1, sysId, testUser4LinuxUser);
    }
    catch (BadRequestException e)
    {
      String msg = e.getMessage();
      passed = msg.contains("SYSLIB_CRED_DELETE_STATIC_MISMATCH");
    }
    Assert.assertTrue(passed, "Expected credential deletion to be rejected");

    // ------------------------
    // Test 4: patch system to revert to dynamic effectiveUserId = ${apiUserId}, get cred
    // -------------------------
    // Patch the system
    rawDataPatch = "{\"effectiveUserId\": \"${apiUserId}\"}";
    patchSystem = new PatchSystem(null, null, TSystem.APIUSERID_VAR, null, null, null, null, null, null,
                                  null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null);
    svc.patchSystem(rOwner1, sysId, patchSystem, rawDataPatch);
    // Retrieve with resolve, check effUser
    tmpSys = svc.getSystem(rOwner1, sysId, null, false, getCredsFalse, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    Assert.assertEquals(tmpSys.getEffectiveUserId(), owner1);
    // Re-create creds for owner1, testuser3. Recall we deleted them above as part of the test
    svcCred.createUserCredential(rOwner1, sysId, owner1, reqCreateCredFakeNoLoginUser, createTmsKeysFalse, skipCredCheckTrue, rawDataEmptyJson);
    svcCred.createUserCredential(rOwner1, sysId, testUser3, reqCreateCred3NoLoginUser, createTmsKeysFalse, skipCredCheckTrue, rawDataEmptyJson);

    // Delete cred for testuser5 before re-creating for the dynamic case
    changeCount = svcCred.deleteUserCredential(rOwner1, sysId, testUser5);
    Assert.assertEquals(changeCount, 1, "Change count incorrect when removing credential for user: " + testUser5);
    cred0 = svcCred.getUserCredential(rFilesSvcOwner1, sysId, testUser5, AuthnMethod.PASSWORD);
    Assert.assertNull(cred0, "Credential not deleted. System name: " + sysId + " User name: " + testUser5);

    // Create "dynamic" cred for testuser5 with userLoginMapping to testuser5LinuxUser
    // This should go under the dynamic secret path in SK
    svcCred.createUserCredential(rOwner1, sysId, testUser5, cred5B_LoginUser, createTmsKeysFalse, skipCredCheckTrue, rawDataEmptyJson);

    // Final checks, retrieve creds for various uses for dynamic case
    tmpSys = svc.getSystem(rFilesSvcOwner1, sysId, AuthnMethod.PASSWORD, false, getCredsTrue, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    checkCredPasswordAndEffectiveUser(tmpSys, reqCreateCredFakeNoLoginUser.getPassword(), owner1, owner1);
    // Get system as testUser3 using files service and should get cred for testUser3
    tmpSys = svc.getSystem(rFilesSvcTestUser3, sysId, AuthnMethod.PASSWORD, false, getCredsTrue, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    checkCredPasswordAndEffectiveUser(tmpSys, reqCreateCred3NoLoginUser.getPassword(), testUser3, testUser3);
    // Get system as testUser5 and check cred created above during dynamic effUser phase
    tmpSys = svc.getSystem(rFilesSvcTestUser5, sysId, AuthnMethod.PASSWORD, false, getCredsTrue, impersonationIdNull, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    checkCredPasswordAndEffectiveUser(tmpSys, cred5B_LoginUser.getPassword(), testUser5, testUser5LinuxUser);
  }

  // Test creating, reading and using a TMS ssh key-pair.
  // - check that required env settings are in place
  // - call the TMS server to
  //    - fetch the TMS version to confirm the server is live
  //    - create a TMS key-pair for the test user on the test host
  //    - fetch the public key info for the test user
  // - Create a Tapis system for use with TMS keys
  // - Register TMS keys for the Tapis system
  // - Login to the Tapis system using TMS keys
  // - List files on the Tapis system
  @Test(enabled = true)
  public void testTMSKeys() throws Exception
  {
    // -------------------------------------------------------------
    // Test direct calls to the TMS server
    // -------------------------------------------------------------
    // Get env variables to make sure we are configured for this test
    String tmsBaseUrl = System.getenv(TMS_TEST_URL_ENV_VAR);
    String tmsUserIdentity = System.getenv(TMS_TEST_TMS_IDENTITY_ENV_VAR);
    String tmsClientId = System.getenv(TMS_TEST_CLIENT_ID_ENV_VAR);
    String tmsClientKey = System.getenv(TMS_TEST_CLIENT_SECRET_ENV_VAR);
    String tmsTestHost = System.getenv(TMS_TEST_HOST_ENV_VAR);
    String tmsTestHostAcct = System.getenv(TMS_TEST_HOST_ACCT_ENV_VAR);
    String tmsTestRP = System.getenv(TMS_TEST_RP_ENV_VAR);
    String tmsTestRPAcct = System.getenv(TMS_TEST_RP_ACCT_ENV_VAR);
    if (StringUtils.isBlank(tmsBaseUrl)) Assert.fail("Missing environment variable. Please set env var: " + TMS_TEST_URL_ENV_VAR);
    if (StringUtils.isBlank(tmsUserIdentity)) Assert.fail("Missing environment variable. Please set env var: " + TMS_TEST_TMS_IDENTITY_ENV_VAR);
    if (StringUtils.isBlank(tmsClientId)) Assert.fail("Missing environment variable. Please set env var: " + TMS_TEST_CLIENT_ID_ENV_VAR);
    if (StringUtils.isBlank(tmsClientKey)) Assert.fail("Missing environment variable. Please set env var: " + TMS_TEST_CLIENT_SECRET_ENV_VAR);
    if (StringUtils.isBlank(tmsTestHost)) Assert.fail("Missing environment variable. Please set env var: " + TMS_TEST_HOST_ENV_VAR);
    if (StringUtils.isBlank(tmsTestHostAcct)) Assert.fail("Missing environment variable. Please set env var: " + TMS_TEST_HOST_ACCT_ENV_VAR);
    if (StringUtils.isBlank(tmsTestRP)) Assert.fail("Missing environment variable. Please set env var: " + TMS_TEST_RP_ENV_VAR);
    if (StringUtils.isBlank(tmsTestRPAcct)) Assert.fail("Missing environment variable. Please set env var: " + TMS_TEST_RP_ACCT_ENV_VAR);
    String privateKeyMasked;
    String respBodyStr;
    // ====================================
    // Call TMS server to get version
    // ====================================
    // Build the request and make the call
    String urlGetVersion = String.format("%s/%s", tmsBaseUrl, TMS_GETVERSION_ENDPOINT);
    Request request = new Request.Builder().url(urlGetVersion).build();
    Call call = httpClient.newCall(request);
    // Use try-with-resources to auto-close the response.
    try (okhttp3.Response response = call.execute())
    {
      Assert.assertNotNull(response);
      Assert.assertNotNull(response.body());
      respBodyStr = response.body().string();
      Assert.assertFalse(StringUtils.isBlank(respBodyStr));
      System.out.println("TMS getVersion response body: " + respBodyStr);
      // If response status code is not 200 it is an error
      Assert.assertEquals(response.code(), 200, "Unable to get version");
    }
    // ====================================
    // Call TMS credential server to generate the keypair and fingerprint
    // ====================================
    // Example test data:
    //    tmsServerReqUrl = "https://tms-server-stage.tacc.utexas.edu:3000/v1/tms/pubkeys/creds";
    //    tmsTenant = "test";
    //    tmsClientId = "testclient1";
    //    tmsClientSecret = "secret1";
    //    String tmsIdentity = "someuser1@eid.utexas.edutestuser1";
    //    String tmsRP = "tacc1";
    //    String tmsRPAcct = "someuser1@tacc.utexas.edu";
    //    String tmsHost = "stampede3";
    //    String tmsHostAccount = "someuser1";
    int numUses = -1;
    int ttlMinutes = -1;
    String urlCreateKeyPair = String.format("%s/%s", tmsBaseUrl, TMS_CREATEKEYS_ENDPOINT);
    // Build the request
    var tmsRequest = new CredUtils.TmsRequest(tmsUserIdentity, tmsTestRP, tmsTestRPAcct, tmsTestHost, tmsTestHostAcct,
                                              TMS_KEY_TYPE_ED25519, numUses, ttlMinutes);
    String reqJsonStr = TapisGsonUtils.getGson(true).toJson(tmsRequest);
    RequestBody body = RequestBody.create(reqJsonStr, MediaType.parse("application/json"));
    Request.Builder requestBuilder = new Request.Builder().url(urlCreateKeyPair).post(body);
    // Add headers for tenant, client id and client secret
    request = requestBuilder.addHeader("X-TMS-CLIENT-ID", tmsClientId)
            .addHeader("X-TMS-CLIENT-SECRET", tmsClientKey)
            .build();
    call = httpClient.newCall(request);
    // Use try-with-resources to auto-close the response.
    try (okhttp3.Response response = call.execute())
    {
      Assert.assertNotNull(response);
      Assert.assertNotNull(response.body());
      respBodyStr = response.body().string();
      Assert.assertFalse(StringUtils.isBlank(respBodyStr));
      System.out.println("TMS createKeyPair response body: " + respBodyStr);
      // If response status code is not in the 200 range it is an error
      int httpRespCode = response.code();
      Assert.assertTrue(httpRespCode >= 200 && httpRespCode < 300, "Unable to create key-pair");
    }
    JsonObject respBodyJson = TapisGsonUtils.getGson().fromJson(respBodyStr, JsonObject.class);
    var privateKeyObj = respBodyJson.get("private_key");
    var publicKeyObj = respBodyJson.get("public_key");
    var publicKeyFingerprintObj = respBodyJson.get("public_key_fingerprint");
    // If any are null it is an error
    Assert.assertNotNull(privateKeyObj);
    Assert.assertNotNull(publicKeyObj);
    Assert.assertNotNull(publicKeyFingerprintObj);
    String tmsPrivateKey = privateKeyObj.getAsString();
    String tmsPublicKey = publicKeyObj.getAsString();
    String tmsPublicKeyFingerprint = publicKeyFingerprintObj.getAsString();
    privateKeyMasked = StringUtils.isBlank(tmsPrivateKey) ? null : SECRETS_MASK;
    // If any are empty it is an error
    Assert.assertFalse(StringUtils.isBlank(tmsPublicKey));
    Assert.assertFalse(StringUtils.isBlank(tmsPrivateKey));
    Assert.assertFalse(StringUtils.isBlank(tmsPublicKeyFingerprint));
    System.out.println("TMS keypair public key: " + tmsPublicKey);
    System.out.println("TMS keypair private key: " + privateKeyMasked);
    System.out.println("TMS keypair fingerprint: " + tmsPublicKeyFingerprint);

    // ====================================
    // Call TMS server to fetch the public key for the keypair generated above
    // ====================================
    String urlGetPubKey = String.format("%s/%s", tmsBaseUrl, TMS_GETPUBKEY_ENDPOINT);
    // Build the request
    var tmsGetPubKeyRequest = new TmsGetPubKeyRequest(tmsTestHostAcct, "1111", tmsTestHost, tmsPublicKeyFingerprint, TMS_KEY_TYPE_ED25519);
    reqJsonStr = TapisGsonUtils.getGson(true).toJson(tmsGetPubKeyRequest);
    body = RequestBody.create(reqJsonStr, MediaType.parse("application/json"));
    requestBuilder = new Request.Builder().url(urlGetPubKey).post(body);
    request = requestBuilder.build();
    call = httpClient.newCall(request);
    // Use try-with-resources to auto-close the response.
    try (okhttp3.Response response = call.execute())
    {
      Assert.assertNotNull(response);
      Assert.assertNotNull(response.body());
      respBodyStr = response.body().string();
      Assert.assertFalse(StringUtils.isBlank(respBodyStr));
      System.out.println("TMS getPubKey response body: " + respBodyStr);
      // If response status code is not 200 it is an error
      Assert.assertEquals(response.code(), 200, "Unable to get public key");
    }
    respBodyJson = TapisGsonUtils.getGson().fromJson(respBodyStr, JsonObject.class);
    var resultCode = respBodyJson.get("result_code");
    var resultMsg = respBodyJson.get("result_msg");
    publicKeyObj = respBodyJson.get("public_key");
    // If any are null it is an error
    Assert.assertNotNull(resultCode);
    Assert.assertNotNull(resultMsg);
    Assert.assertNotNull(publicKeyObj);
    tmsPublicKey = publicKeyObj.getAsString();
    String resultMsgStr = resultMsg.getAsString();
    String resultCodeStr = resultCode.getAsString();
    // If any are empty it is an error
    Assert.assertFalse(StringUtils.isBlank(tmsPrivateKey));
    Assert.assertFalse(StringUtils.isBlank(resultMsgStr));
    Assert.assertFalse(StringUtils.isBlank(resultCodeStr));
    System.out.println("TMS getPubKey public key: " + tmsPublicKey);
    System.out.println("TMS getPubKey result_code: " + resultCodeStr);
    System.out.println("TMS getPubKey result_msg: " + resultMsgStr);
  }

  // TODO *********************************************************************************
  // TODO *********************************************************************************
  // TODO *********************************************************************************
  // Test TMS keys through the Systems and Files service
  // Test creating, reading and (TODO using) a TMS ssh key-pair.
  // - check that required env settings are in place
  // - Create a Tapis system for use with TMS keys
  // - Register TMS keys for the Tapis system
  // - Login to the Tapis system using TMS keys
  // - List files on the Tapis system
  @Test(enabled = true)
  public void testTapisTMSKeys() throws Exception
  {
    // -------------------------------------------------------------
    // Test direct calls to the TMS server
    // -------------------------------------------------------------
    // Get env variables to make sure we are configured for this test
    String tmsBaseUrl = System.getenv(TMS_TEST_URL_ENV_VAR);
    String tmsUserIdentity = System.getenv(TMS_TEST_TAPIS_TMS_IDENTITY_ENV_VAR);
    String tmsClientId = System.getenv(TMS_TEST_TAPIS_CLIENT_ID_ENV_VAR);
    String tmsClientKey = System.getenv(TMS_TEST_TAPIS_CLIENT_SECRET_ENV_VAR);
    String tmsTestHost = System.getenv(TMS_TEST_TAPIS_HOST_ENV_VAR);
    String tmsTestHostAcct = System.getenv(TMS_TEST_TAPIS_HOST_ACCT_ENV_VAR);
    String tmsTestRP = System.getenv(TMS_TEST_TAPIS_RP_ENV_VAR);
    String tmsTestRPAcct = System.getenv(TMS_TEST_TAPIS_RP_ACCT_ENV_VAR);
    if (StringUtils.isBlank(tmsBaseUrl)) Assert.fail("Missing environment variable. Please set env var: " + TMS_TEST_URL_ENV_VAR);
    if (StringUtils.isBlank(tmsUserIdentity)) Assert.fail("Missing environment variable. Please set env var: " + TMS_TEST_TAPIS_TMS_IDENTITY_ENV_VAR);
    if (StringUtils.isBlank(tmsClientId)) Assert.fail("Missing environment variable. Please set env var: " + TMS_TEST_TAPIS_CLIENT_ID_ENV_VAR);
    if (StringUtils.isBlank(tmsClientKey)) Assert.fail("Missing environment variable. Please set env var: " + TMS_TEST_TAPIS_CLIENT_SECRET_ENV_VAR);
    if (StringUtils.isBlank(tmsTestHost)) Assert.fail("Missing environment variable. Please set env var: " + TMS_TEST_TAPIS_HOST_ENV_VAR);
    if (StringUtils.isBlank(tmsTestHostAcct)) Assert.fail("Missing environment variable. Please set env var: " + TMS_TEST_TAPIS_HOST_ACCT_ENV_VAR);
    if (StringUtils.isBlank(tmsTestRP)) Assert.fail("Missing environment variable. Please set env var: " + TMS_TEST_TAPIS_RP_ENV_VAR);
    if (StringUtils.isBlank(tmsTestRPAcct)) Assert.fail("Missing environment variable. Please set env var: " + TMS_TEST_TAPIS_RP_ACCT_ENV_VAR);
    String privateKeyMasked;
    String respBodyStr;
    // ====================================
    // Call TMS server to get version
    // ====================================
    // Build the request and make the call
    String urlGetVersion = String.format("%s/%s", tmsBaseUrl, TMS_GETVERSION_ENDPOINT);
    Request request = new Request.Builder().url(urlGetVersion).build();
    Call call = httpClient.newCall(request);
    // Use try-with-resources to auto-close the response.
    try (okhttp3.Response response = call.execute())
    {
      Assert.assertNotNull(response);
      Assert.assertNotNull(response.body());
      respBodyStr = response.body().string();
      Assert.assertFalse(StringUtils.isBlank(respBodyStr));
      System.out.println("TMS getVersion response body: " + respBodyStr);
      // If response status code is not 200 it is an error
      Assert.assertEquals(response.code(), 200, "Unable to get version");
    }
    // ====================================
    // Call TMS credential server to generate the keypair and fingerprint
    // ====================================
    // Example test data:
    //    tmsServerReqUrl = "https://tms-server-stage.tacc.utexas.edu:3000/v1/tms/pubkeys/creds";
    //    tmsTenant = "test";
    //    tmsClientId = "testclient1";
    //    tmsClientSecret = "secret1";
    //    String tmsIdentity = "someuser1@eid.utexas.edutestuser1";
    //    String tmsRP = "tacc1";
    //    String tmsRPAcct = "someuser1@tacc.utexas.edu";
    //    String tmsHost = "stampede3";
    //    String tmsHostAccount = "someuser1";
    int numUses = -1;
    int ttlMinutes = -1;
    String urlCreateKeyPair = String.format("%s/%s", tmsBaseUrl, TMS_CREATEKEYS_ENDPOINT);
    // Build the request
    var tmsRequest = new CredUtils.TmsRequest(tmsUserIdentity, tmsTestRP, tmsTestRPAcct, tmsTestHost, tmsTestHostAcct,
            TMS_KEY_TYPE_ED25519, numUses, ttlMinutes);
    String reqJsonStr = TapisGsonUtils.getGson(true).toJson(tmsRequest);
    RequestBody body = RequestBody.create(reqJsonStr, MediaType.parse("application/json"));
    Request.Builder requestBuilder = new Request.Builder().url(urlCreateKeyPair).post(body);
    // Add headers for tenant, client id and client secret
    request = requestBuilder.addHeader("X-TMS-CLIENT-ID", tmsClientId)
            .addHeader("X-TMS-CLIENT-SECRET", tmsClientKey)
            .build();
    call = httpClient.newCall(request);
    // Use try-with-resources to auto-close the response.
    try (okhttp3.Response response = call.execute())
    {
      Assert.assertNotNull(response);
      Assert.assertNotNull(response.body());
      respBodyStr = response.body().string();
      Assert.assertFalse(StringUtils.isBlank(respBodyStr));
      System.out.println("TMS createKeyPair response body: " + respBodyStr);
      // If response status code is not in the 200 range it is an error
      int httpRespCode = response.code();
      Assert.assertTrue(httpRespCode >= 200 && httpRespCode < 300,
              "Unable to create key-pair. Response code: " + httpRespCode);
    }
    JsonObject respBodyJson = TapisGsonUtils.getGson().fromJson(respBodyStr, JsonObject.class);
    var privateKeyObj = respBodyJson.get("private_key");
    var publicKeyObj = respBodyJson.get("public_key");
    var publicKeyFingerprintObj = respBodyJson.get("public_key_fingerprint");
    // If any are null it is an error
    Assert.assertNotNull(privateKeyObj);
    Assert.assertNotNull(publicKeyObj);
    Assert.assertNotNull(publicKeyFingerprintObj);
    String tmsPrivateKey = privateKeyObj.getAsString();
    String tmsPublicKey = publicKeyObj.getAsString();
    String tmsPublicKeyFingerprint = publicKeyFingerprintObj.getAsString();
    privateKeyMasked = StringUtils.isBlank(tmsPrivateKey) ? null : SECRETS_MASK;
    // If any are empty it is an error
    Assert.assertFalse(StringUtils.isBlank(tmsPublicKey));
    Assert.assertFalse(StringUtils.isBlank(tmsPrivateKey));
    Assert.assertFalse(StringUtils.isBlank(tmsPublicKeyFingerprint));
    System.out.println("TMS keypair public key: " + tmsPublicKey);
    System.out.println("TMS keypair private key: " + privateKeyMasked);
    System.out.println("TMS keypair fingerprint: " + tmsPublicKeyFingerprint);

    // ====================================
    // Call TMS server to fetch the public key for the keypair generated above
    // ====================================
    String urlGetPubKey = String.format("%s/%s", tmsBaseUrl, TMS_GETPUBKEY_ENDPOINT);
    // Build the request
    var tmsGetPubKeyRequest = new TmsGetPubKeyRequest(tmsTestHostAcct, "1111", tmsTestHost, tmsPublicKeyFingerprint, TMS_KEY_TYPE_ED25519);
    reqJsonStr = TapisGsonUtils.getGson(true).toJson(tmsGetPubKeyRequest);
    body = RequestBody.create(reqJsonStr, MediaType.parse("application/json"));
    requestBuilder = new Request.Builder().url(urlGetPubKey).post(body);
    request = requestBuilder.build();
    call = httpClient.newCall(request);
    // Use try-with-resources to auto-close the response.
    try (okhttp3.Response response = call.execute())
    {
      Assert.assertNotNull(response);
      Assert.assertNotNull(response.body());
      respBodyStr = response.body().string();
      Assert.assertFalse(StringUtils.isBlank(respBodyStr));
      System.out.println("TMS getPubKey response body: " + respBodyStr);
      // If response status code is not 200 it is an error
      Assert.assertEquals(response.code(), 200, "Unable to get public key");
    }
    respBodyJson = TapisGsonUtils.getGson().fromJson(respBodyStr, JsonObject.class);
    var resultCode = respBodyJson.get("result_code");
    var resultMsg = respBodyJson.get("result_msg");
    publicKeyObj = respBodyJson.get("public_key");
    // If any are null it is an error
    Assert.assertNotNull(resultCode);
    Assert.assertNotNull(resultMsg);
    Assert.assertNotNull(publicKeyObj);
    tmsPublicKey = publicKeyObj.getAsString();
    String resultMsgStr = resultMsg.getAsString();
    String resultCodeStr = resultCode.getAsString();
    // If any are empty it is an error
    Assert.assertFalse(StringUtils.isBlank(tmsPrivateKey));
    Assert.assertFalse(StringUtils.isBlank(resultMsgStr));
    Assert.assertFalse(StringUtils.isBlank(resultCodeStr));
    System.out.println("TMS getPubKey public key: " + tmsPublicKey);
    System.out.println("TMS getPubKey result_code: " + resultCodeStr);
    System.out.println("TMS getPubKey result_msg: " + resultMsgStr);
    // TODO *********************************************************************************
    // TODO *********************************************************************************
    // TODO *********************************************************************************
//    // -------------------------------------------------------------
//    // -------------------------------------------------------------
//    // Create a system for use with TMS, must have a dynamic effectiveUserId, so effUsr = apiUserId
//    TSystem sys0 = systems[41];
//    String sysId = sys0.getId();
//    sys0.setEffectiveUserId(TSystem.APIUSERID_VAR); // "${apiUserId}"
//    sys0.setHost(tmsTestHost);
//    sys0.setDefaultAuthnMethod(AuthnMethod.TMS_KEYS);
//    // Create the system
//    svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson);
//    TSystem tmpSys = svc.getSystem(rOwner1, sysId, null, false, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
//    Assert.assertNotNull(tmpSys, "Failed to create item: " + sysId);
//    System.out.println("Found item: " + sysId);
//    // Share the system with test user
//    SystemShare systemShare;
//    String rawDataShare = "{\"users\": [\"" + tmsTestUser + "\"]}";
//    systemShare = TapisGsonUtils.getGson().fromJson(rawDataShare, SystemShare.class);
//    svc.shareSystem(rOwner1, sysId, systemShare);
//    // Register credentials for TMS test user
//    svcCred.createUserCredential(rOwner1, sysId, testUser2, reqCreateCredFakeNoLoginUser, createTmsKeysTrue, skipCredCheckTrue, rawDataEmptyJson);
//    Credential cred = svcCred.getUserCredential(rFilesSvcOwner1, sysId, testUser2, AuthnMethod.TMS_KEYS);
//    Assert.assertNotNull(cred);
//    Assert.assertNotNull(cred.getTmsPrivateKey());
//    Assert.assertNotNull(cred.getTmsPublicKey());
//    Assert.assertNotNull(cred.getTmsFingerprint());
//    privateKeyMasked = StringUtils.isBlank(cred.getTmsPrivateKey()) ? null : SECRETS_MASK;
//    System.out.printf("SysId: %s TMS keypair public key: %s%n", sysId, cred.getTmsPublicKey());
//    System.out.printf("SysId: %s TMS keypair private key: %s%n", sysId, privateKeyMasked);
//    System.out.printf("SysId: %s TMS keypair fingerprint: %s%n", sysId, cred.getTmsFingerprint());
//    // Validate credentials
//    Credential checkedCred = svcCred.checkUserCredential(rOwner1, sysId, tmsTestUser, AuthnMethod.TMS_KEYS);
//    Assert.assertEquals(checkedCred.getValidationResult(), Boolean.TRUE);
//
//    // Check that we are not able to create TMS keys for a tenant not in the allowed list.
//    // Update config to only allow TMS keys in tacc tenants
//    RuntimeParameters.getInstance().setTmsAllowedTenants("tacc");
//    boolean pass = false;
//    try
//    {
//      svcCred.createUserCredential(rOwner1, sysId, testUser2, reqCreateCredFakeNoLoginUser, createTmsKeysTrue, skipCredCheckTrue, rawDataEmptyJson);
//      Assert.fail("System checkUserCredential call should have thrown an exception when tenant not in TMS allowed list");
//    }
//    catch (Exception e)
//    {
//      String msg = e.getMessage();
//      Assert.assertTrue(msg.contains("SYSLIB_CRED_TMS_KEYS_TENANT_NOT_ALLOWED"));
//      pass = true;
//    }
//    Assert.assertTrue(pass);
//    // Attempt to register credentials but use createTmsKeys=false. Should fail with error SYSLIB_CRED_TMS_KEYS_BAD_ARG.
//    pass = false;
//    try
//    {
//      svcCred.createUserCredential(rOwner1, sysId, testUser2, reqCreateCredFakeNoLoginUser, createTmsKeysFalse, skipCredCheckTrue, rawDataEmptyJson);
//      Assert.fail("System checkUserCredential call should throw exception when createTmsKeys is FALSE and system uses TMS.");
//    }
//    catch (Exception e)
//    {
//      String msg = e.getMessage();
//      Assert.assertTrue(msg.contains("SYSLIB_CRED_TMS_KEYS_BAD_ARG"));
//      pass = true;
//    }
//    Assert.assertTrue(pass);
//    pass = false;
  }

  // Test creating, reading and deleting user credentials for a system
  //  for the case of a static effectiveUserId
  // Also check that for static eff user credential is not deleted and credInfo record is switched to new user.
  @Test
  public void testUserCredentialsStaticEffUser() throws Exception
  {
    // Create a system where effectiveUserId is static and credentials are provided with system definition.
    TSystem sys0 = systems[28];
    Credential cred1 = fakeCredNoLoginUserMapping;
    sys0.setEffectiveUserId(effectiveUserId1);
    sys0.setAuthnCredential(cred1);
    svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson);

    // Get system as owner using files service, should get cred for static effUser
    TSystem tmpSys = svc.getSystem(rFilesSvcOwner1, sys0.getId(), AuthnMethod.PASSWORD, requireExecPermFalse,
                                   getCredsTrue, impersonationIdNull, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    Credential cred0 = tmpSys.getAuthnCredential();
    Assert.assertNotNull(cred0, "AuthnCredential should not be null");
    Assert.assertEquals(cred0.getAuthnMethod(), AuthnMethod.PASSWORD);
    Assert.assertNotNull(cred0.getPassword(), "AuthnCredential password should not be null");
    Assert.assertEquals(cred0.getPassword(), cred1.getPassword());
    // Make sure cred has correct loginUser, the static value
    Assert.assertEquals(cred0.getLoginUser(), effectiveUserId1, "Incorrect loginUser. Should be static effUser");

    // Fetch credentials directly using targetUser=<static effUser>
    cred0 = svcCred.getUserCredential(rFilesSvcOwner1, sys0.getId(), effectiveUserId1, AuthnMethod.PASSWORD);
    Assert.assertNotNull(cred0, "AuthnCredential should not be null");
    Assert.assertEquals(cred0.getAuthnMethod(), AuthnMethod.PASSWORD);
    Assert.assertNotNull(cred0.getPassword(), "AuthnCredential password should not be null");
    Assert.assertEquals(cred0.getPassword(), cred1.getPassword());
    Assert.assertEquals(cred0.getLoginUser(), effectiveUserId1, "Incorrect loginUser. Should be static effUser");

    // Owner should have no credentials
    cred0 = svcCred.getUserCredential(rFilesSvcOwner1, sys0.getId(), owner1, AuthnMethod.PASSWORD);
    Assert.assertNull(cred0, "AuthnCredential should be null for owner");

    // When impersonating should still get back same cred and loginUser
    // Give testUser4 READ access to the system. Normally this would be done through sharing and call would
    // be made with impersonationId set to the system owner but here we are testing loginUser mapping, not impersonation.
    svc.grantUserPermissions(rOwner1, sys0.getId(), testUser4, testPermsREAD, rawDataEmptyJson);
    tmpSys = svc.getSystem(rFilesSvcTestUser3, sys0.getId(), AuthnMethod.PASSWORD, requireExecPermFalse, getCredsTrue,
                           testUser4, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    cred0 = tmpSys.getAuthnCredential();
    Assert.assertNotNull(cred0, "AuthnCredential should not be null");
    Assert.assertEquals(cred0.getAuthnMethod(), AuthnMethod.PASSWORD);
    Assert.assertNotNull(cred0.getPassword(), "AuthnCredential password should not be null");
    Assert.assertEquals(cred0.getPassword(), cred1.getPassword());
    Assert.assertEquals(cred0.getLoginUser(), effectiveUserId1, "Incorrect loginUser. Should be static effUser");

    // Before changing owner, confirm there is no credInfo for new owner and there is one for old owner.
    CredentialInfo credInfo = credUtils.getCredInfo(rTestUser5, tmpSys, rTestUser5.getOboUserId(), !tmpSys.isDynamicEffectiveUser());
    Assert.assertNull(credInfo, "CredentialInfo for new owner should be null");
    credInfo = credUtils.getCredInfo(rOwner1, tmpSys, rOwner1.getOboUserId(), !tmpSys.isDynamicEffectiveUser());
    Assert.assertNotNull(credInfo, "CredentialInfo for old owner should not be null");
    // Change the owner.
    svc.changeSystemOwner(rOwner1, sys0.getId(), testUser5);
    // Change the owner. Confirm that old credInfo record is gone and new one is created.
    credInfo = credUtils.getCredInfo(rOwner1, tmpSys, rOwner1.getOboUserId(), !tmpSys.isDynamicEffectiveUser());
    Assert.assertNull(credInfo, "CredentialInfo for old owner should be null");
    credInfo = credUtils.getCredInfo(rTestUser5, tmpSys, rTestUser5.getOboUserId(), !tmpSys.isDynamicEffectiveUser());
    Assert.assertNotNull(credInfo, "CredentialInfo for new owner should not be null");
    // Fetch credentials for static effUser to confirm they did not get deleted.
    tmpSys = svc.getSystem(rFilesSvcTestUser5, sys0.getId(), AuthnMethod.PASSWORD, requireExecPermFalse,
                           getCredsTrue, impersonationIdNull, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    cred0 = tmpSys.getAuthnCredential();
    Assert.assertNotNull(cred0, "AuthnCredential should not be null");
    Assert.assertEquals(cred0.getAuthnMethod(), AuthnMethod.PASSWORD);
    Assert.assertNotNull(cred0.getPassword(), "AuthnCredential password should not be null");
    Assert.assertEquals(cred0.getPassword(), cred1.getPassword());
    Assert.assertEquals(cred0.getLoginUser(), effectiveUserId1, "Incorrect loginUser. Should be static effUser");
  }

  // Test creating, reading and deleting user credentials when user is not the owner, dynamic effectiveUserId
  // System owner: "owner1", other user: "testuser5"
  // Test that user can create and remove credentials when:
  //    - user only has READ perm
  //    - user only has MODIFY perm
  //    - user only has share access
  // Test that user cannot create credentials when:
  //    - user does not have READ perm or shared access
  //    - user has READ access but System has a static effUser.
  // Also check that credInfo records are created and deleted as expected
  @Test
  public void testUserCredentialsNotOwner() throws Exception
  {
    // Create a system where effectiveUserId is dynamic.
    TSystem sys0 = systems[2];
    String sysId = sys0.getId();
    sys0.setEffectiveUserId(TSystem.APIUSERID_VAR);
    boolean isStaticEffUser = false;
    TSystem tmpSys = svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson);
    Assert.assertNotNull(tmpSys, "Failed to create item: " + sys0.getId());
    System.out.println("Created item: " + sys0.getId());
    // Should have credInfo record for owner with hasCreds = false
    CredentialInfo ci = dao.getCredInfo(tenantName, sysId, owner1, isStaticEffUser);
    Assert.assertNotNull(ci, "Missing credInfo record for sys owner.");
    Assert.assertFalse(ci.hasCredentials(), "CredInfo.hasCredentials should be false.");

    // Cleanup from any previous runs
    String rawDataShare = "{\"users\": [\"" + testUser5 + "\"]}";
    SystemShare systemShare = TapisGsonUtils.getGson().fromJson(rawDataShare, SystemShare.class);
    svc.unshareSystemPublicly(rOwner1, sysId);
    svc.unshareSystem(rOwner1, sysId, systemShare);
    svc.revokeUserPermissions(rOwner1, sys0.getId(), testUser5, testPermsREADMODIFY, rawDataEmptyJson);

    // Register credential for owner
    ReqCreateCredential reqCreateCred1 = new ReqCreateCredential("fakePassword1", "fakePrivateKey1", "fakePublicKey1",
                                      "fakeAccessKey1", "fakeAccessSecret1", "fakeAccessToken1", "fakeRefreshToken1",
                                      "fakeCert1", null, null, null);
    svcCred.createUserCredential(rOwner1, sysId, owner1, reqCreateCred1, createTmsKeysFalse, skipCredCheckTrue, rawDataEmptyJson);
    ci = dao.getCredInfo(tenantName, sysId, owner1, isStaticEffUser);
    Assert.assertNotNull(ci, "Missing credInfo record for sys owner.");
    Assert.assertTrue(ci.hasCredentials(), "CredInfo.hasCredentials should be true.");

    // Get system as owner using files service, should get cred for owner
    tmpSys = svc.getSystem(rFilesSvcOwner1, sys0.getId(), AuthnMethod.PASSWORD, requireExecPermFalse,
                           getCredsTrue, impersonationIdNull, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    Credential cred0 = tmpSys.getAuthnCredential();
    Assert.assertNotNull(cred0, "AuthnCredential should not be null");
    Assert.assertEquals(cred0.getAuthnMethod(), AuthnMethod.PASSWORD);
    Assert.assertNotNull(cred0.getPassword(), "AuthnCredential password should not be null");
    Assert.assertEquals(cred0.getPassword(), reqCreateCred1.getPassword());

    // Initially user testUser5 should not be able to set a cred.
    boolean pass = false;
    try { svcCred.createUserCredential(rTestUser5, sysId, testUser5, reqCreateCred1, createTmsKeysFalse, skipCredCheckTrue, rawDataEmptyJson); }
    catch (ForbiddenException e)
    {
      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_UNAUTH"));
      pass = true;
    }
    Assert.assertTrue(pass);
    pass = false;
    try { svcCred.deleteUserCredential(rTestUser5, sysId, testUser5); }
    catch (ForbiddenException e)
    {
      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_UNAUTH"));
      pass = true;
    }
    Assert.assertTrue(pass);

    // Grant READ perm, now user should be able to set cred
    svc.grantUserPermissions(rOwner1, sys0.getId(), testUser5, testPermsREAD, rawDataEmptyJson);
    svcCred.createUserCredential(rTestUser5, sysId, testUser5, reqCreateCred1, createTmsKeysFalse, skipCredCheckTrue, rawDataEmptyJson);
    ci = dao.getCredInfo(tenantName, sysId, testUser5, isStaticEffUser);
    Assert.assertNotNull(ci, "Missing credInfo record for testuser5.");
    Assert.assertTrue(ci.hasCredentials(), "CredInfo.hasCredentials should be true.");
    svcCred.deleteUserCredential(rTestUser5, sysId, testUser5);
    ci = dao.getCredInfo(tenantName, sysId, testUser5, isStaticEffUser);
    Assert.assertNull(ci, "CredInfo record should be null for testuser5.");

    // Revoke READ perm and grant MODIFY perm. User should be able to set cred.
    svc.revokeUserPermissions(rOwner1, sys0.getId(), testUser5, testPermsREAD, rawDataEmptyJson);
    svc.grantUserPermissions(rOwner1, sys0.getId(), testUser5, testPermsMODIFY, rawDataEmptyJson);
    svcCred.createUserCredential(rTestUser5, sysId, testUser5, reqCreateCred1, createTmsKeysFalse, skipCredCheckTrue, rawDataEmptyJson);
    svcCred.deleteUserCredential(rTestUser5, sysId, testUser5);

    // Revoke MODIFY perm and share system. User should be able to set cred.
    svc.revokeUserPermissions(rOwner1, sys0.getId(), testUser5, testPermsMODIFY, rawDataEmptyJson);
    svc.shareSystem(rOwner1, sysId, systemShare);
    svcCred.createUserCredential(rTestUser5, sysId, testUser5, reqCreateCred1, createTmsKeysFalse, skipCredCheckTrue, rawDataEmptyJson);
    svcCred.deleteUserCredential(rTestUser5, sysId, testUser5);

    // Unshare and then share publicly. User should be able to set cred
    svc.unshareSystem(rOwner1, sysId, systemShare);
    svc.shareSystemPublicly(rOwner1, sysId);
    svcCred.createUserCredential(rTestUser5, sysId, testUser5, reqCreateCred1, createTmsKeysFalse, skipCredCheckTrue, rawDataEmptyJson);
    svcCred.deleteUserCredential(rTestUser5, sysId, testUser5);

    // Unshare public and now testUser5 should again be denied
    svc.unshareSystemPublicly(rOwner1, sysId);
    pass = false;
    try { svcCred.createUserCredential(rTestUser5, sysId, testUser5, reqCreateCred1, createTmsKeysFalse, skipCredCheckTrue, rawDataEmptyJson); }
    catch (ForbiddenException e)
    {
      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_UNAUTH"));
      pass = true;
    }
    Assert.assertTrue(pass);
    pass = false;
    try { svcCred.deleteUserCredential(rTestUser5, sysId, testUser5); }
    catch (ForbiddenException e)
    {
      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_UNAUTH"));
      pass = true;
    }
    Assert.assertTrue(pass);

    // Patch system to have static effUser.
    String rawDataPatch = "{\"effectiveUserId\": \"" + testUser5LinuxUser + "\"}";
    PatchSystem patchSystem = new PatchSystem(null, null, testUser5LinuxUser, null, null, null, null, null, null,
            null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null);
    svc.patchSystem(rOwner1, sysId, patchSystem, rawDataPatch);
    isStaticEffUser = true;
    // Owner should still be able to set cred.
    svcCred.createUserCredential(rOwner1, sysId, testUser5LinuxUser, reqCreateCred1, createTmsKeysFalse, skipCredCheckTrue, rawDataEmptyJson);
    ci = dao.getCredInfo(tenantName, sysId, owner1, isStaticEffUser);
    Assert.assertNotNull(ci, "Missing credInfo record for sys owner.");
    Assert.assertTrue(ci.hasCredentials(), "CredInfo.hasCredentials should be true.");
    Assert.assertEquals(ci.getHostLoginUser(), testUser5LinuxUser);

    // Attempt to register credential for a different static user. Request should be rejected as invalid
    pass = false;
    try { svcCred.createUserCredential(rOwner1, sysId, testUser4LinuxUser, reqCreateCred1, createTmsKeysFalse, skipCredCheckTrue, rawDataEmptyJson); }
    catch (BadRequestException e)
    {
      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_CRED_CREATE_STATIC_MISMATCH"));
      pass = true;
    }
    Assert.assertTrue(pass);

    // Patch system to have different static user.
    // Existing credInfo record should be updated for new hostLoginUser.
    // And credentials in SK for previous static effUser should be removed.
    rawDataPatch = "{\"effectiveUserId\": \"" + testUser4LinuxUser + "\"}";
    patchSystem = new PatchSystem(null, null, testUser4LinuxUser, null, null, null, null, null, null,
          null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null);
    svc.patchSystem(rOwner1, sysId, patchSystem, rawDataPatch);
    ci = dao.getCredInfo(tenantName, sysId, owner1, isStaticEffUser);
    Assert.assertNotNull(ci, "Missing credInfo record for sys owner.");
    Assert.assertEquals(ci.getHostLoginUser(), testUser4LinuxUser);
    Assert.assertFalse(ci.hasCredentials(), "CredInfo.hasCredentials should be false.");
    Credential cred = svcCred.getUserCredential(rFilesSvcOwner1, sysId, testUser5LinuxUser, null);
    Assert.assertNull(cred, "Credential in SK not deleted for static effUser. effUser = " + testUser5LinuxUser);

    // Other user should not be able to set cred, even when they have permission for the system and the targetUser
    //   for the cred is the same as the user's tapis username.
    svc.grantUserPermissions(rOwner1, sys0.getId(), testUser5, testPermsREAD, rawDataEmptyJson);
    pass = false;
    try { svcCred.createUserCredential(rTestUser5, sysId, testUser5, reqCreateCred1, createTmsKeysFalse, skipCredCheckTrue, rawDataEmptyJson); }
    catch (ForbiddenException e)
    {
      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_UNAUTH"));
      pass = true;
    }
    Assert.assertTrue(pass);
    pass = false;
    try { svcCred.deleteUserCredential(rTestUser5, sysId, testUser5LinuxUser); }
    catch (ForbiddenException e)
    {
      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_UNAUTH"));
      pass = true;
    }
    Assert.assertTrue(pass);
  }

  // Test various cases when system is missing
  //  - get system
  //  - isEnabled
  //  - get owner with no system
  //  - get perm with no system
  //  - grant perm with no system
  //  - revoke perm with no system
  //  - get credential with no system
  //  - create credential with no system
  //  - delete credential with no system
  @Test
  public void testMissingSystem() throws Exception
  {
    String fakeSystemName = "AMissingSystemName";
    String fakeUserName = "AMissingUserName";
    int changeCount;
    boolean pass;
    // Make sure system does not exist
    Assert.assertFalse(svc.checkForSystem(rOwner1, fakeSystemName, true));

    // Get TSystem with no system should return null
    TSystem tmpSys = svc.getSystem(rOwner1, fakeSystemName, null, false, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    Assert.assertNull(tmpSys, "TSystem not null for non-existent system");

    // Delete system with no system should throw a NotFound exception
    pass = false;
    try { svc.deleteSystem(rOwner1, fakeSystemName); }
    catch (NotFoundException nfe)
    {
      pass = true;
    }
    Assert.assertTrue(pass);

    // isEnabled check with no resource should throw a NotFound exception
    pass = false;
    try { svc.isEnabled(rOwner1, fakeSystemName); }
    catch (NotFoundException nfe)
    {
      pass = true;
    }
    Assert.assertTrue(pass);

    // Get owner with no system should return null
    String owner = svc.getSystemOwner(rOwner1, fakeSystemName);
    Assert.assertNull(owner, "Owner not null for non-existent system.");

    // Get perms with no system should throw exception
    pass = false;
    try { svc.getUserPermissions(rOwner1, fakeSystemName, fakeUserName); }
    catch (NotFoundException nfe)
    {
      pass = true;
    }
    Assert.assertTrue(pass);

    // Revoke perm with no system should return 0 changes
    changeCount = svc.revokeUserPermissions(rOwner1, fakeSystemName, fakeUserName, testPermsREADMODIFY, rawDataEmptyJson);
    Assert.assertEquals(changeCount, 0, "Change count incorrect when revoking perms for non-existent system.");

    // Grant perm with no system should throw an exception
    pass = false;
    try { svc.grantUserPermissions(rOwner1, fakeSystemName, fakeUserName, testPermsREADMODIFY, rawDataEmptyJson); }
    catch (NotFoundException nfe)
    {
      pass = true;
    }
    Assert.assertTrue(pass);

    //Get credential with no system should return null
    Credential cred = svcCred.getUserCredential(rOwner1, fakeSystemName, fakeUserName, AuthnMethod.PKI_KEYS);
    Assert.assertNull(cred, "Credential was not null for non-existent system");

    // Create credential with no system should throw an exception
    pass = false;
    try { svcCred.createUserCredential(rOwner1, fakeSystemName, fakeUserName, reqCredFake, createTmsKeysFalse, skipCredCheckTrue, rawDataEmptyJson); }
    catch (NotFoundException nfe)
    {
      pass = true;
    }
    Assert.assertTrue(pass);

    // Delete credential with no system should 0 changes
    changeCount = svcCred.deleteUserCredential(rOwner1, fakeSystemName, fakeUserName);
    Assert.assertEquals(changeCount, 0, "Change count incorrect when deleting a user credential for non-existent system.");
  }

  // Test Auth denials
  // - testUser0 - no perms, not owner
  // - testUser3 - READ perm
  // - testUser2 - MODIFY perm
  // NOTE: owner1 is owner - all perms
  //
  @Test
  public void testAuthDeny() throws Exception
  {
    // NOTE: By default seed data has owner as owner1 == "owner1"
    TSystem sys0 = systems[12];
    String systemId = sys0.getId();
    PatchSystem patchSys = new PatchSystem("description PATCHED", "hostPATCHED", "effUserPATCHED",
            prot2.getAuthnMethod(), prot2.getPort(), prot2.isUseProxy(), prot2.getProxyHost(), prot2.getProxyPort(),
            dtnSystemFakeHostname, jobRuntimes1, jobWorkingDir1, jobEnvVariables1, jobMaxJobs1,
            jobMaxJobsPerUser1, canRunBatchTrue, enableCmdPrefixTrue, mpiCmd1, batchScheduler1, logicalQueueList1,
            batchDefaultLogicalQueue1, batchSchedulerProfile1, capList2, tags2, notes2, importRefId2, allowChildrenFalse);

    // CREATE - Deny user not owner/admin, deny service calling as itself
    boolean pass = false;
    try { svc.createSystem(rTestUser0, sys0, skipCredCheckTrue, rawDataEmptyJson); }
    catch (ForbiddenException e)
    {
      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_UNAUTH"));
      pass = true;
    }
    Assert.assertTrue(pass);
    pass = false;
    try { svc.createSystem(rFilesSvcAsFiles, sys0, skipCredCheckTrue, rawDataEmptyJson); }
    catch (ForbiddenException e)
    {
      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_UNAUTH"));
      pass = true;
    }
    Assert.assertTrue(pass);

    // Create system for remaining auth access tests
    Credential cred0 = fakeCredNoLoginUserMapping;
    sys0.setAuthnCredential(cred0);
    svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson);
    // Grant testUesr3 - READ
    svc.grantUserPermissions(rOwner1, systemId, testUser3, testPermsREAD, rawDataEmptyJson);
    // Grant testUser2 - MODIFY
    svc.grantUserPermissions(rOwner1, systemId, testUser2, testPermsMODIFY, rawDataEmptyJson);

    // READ - deny user not owner/admin and no READ or MODIFY access
    pass = false;
    try { svc.getSystem(rTestUser0, systemId, null, false, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse); }
    catch (ForbiddenException e)
    {
      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_UNAUTH"));
      pass = true;
    }
    Assert.assertTrue(pass);

    // EXECUTE - deny user not owner/admin with READ but not EXECUTE
    pass = false;
    try { svc.getSystem(rTestUser3, systemId, null, true, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse); }
    catch (ForbiddenException e)
    {
      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_UNAUTH"));
      pass = true;
    }
    Assert.assertTrue(pass);

    // MODIFY Deny user with no READ or MODIFY, deny user with only READ
    pass = false;
    try { svc.patchSystem(rTestUser0, systemId, patchSys, rawDataEmptyJson); }
    catch (ForbiddenException e)
    {
      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_UNAUTH"));
      pass = true;
    }
    Assert.assertTrue(pass);
    pass = false;
    try { svc.patchSystem(rTestUser3, systemId, patchSys, rawDataEmptyJson); }
    catch (ForbiddenException e)
    {
      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_UNAUTH"));
      pass = true;
    }
    Assert.assertTrue(pass);

    // DELETE - deny user not owner/admin
    pass = false;
    try { svc.deleteSystem(rTestUser3, systemId); }
    catch (ForbiddenException e)
    {
      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_UNAUTH"));
      pass = true;
    }
    Assert.assertTrue(pass);

    // CHANGE_OWNER - deny user not owner/admin
    pass = false;
    try { svc.changeSystemOwner(rTestUser3, systemId, testUser2); }
    catch (ForbiddenException e)
    {
      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_UNAUTH"));
      pass = true;
    }
    Assert.assertTrue(pass);

    // GET_PERMS - deny user not owner/admin and no READ or MODIFY access
    pass = false;
    try { svc.getUserPermissions(rTestUser0, systemId, owner1); }
    catch (ForbiddenException e)
    {
      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_UNAUTH"));
      pass = true;
    }
    Assert.assertTrue(pass);

    // GRANT_PERMS - deny user not owner/admin
    pass = false;
    try { svc.grantUserPermissions(rTestUser3, systemId, testUser0, testPermsREADMODIFY, rawDataEmptyJson); }
    catch (ForbiddenException e)
    {
      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_UNAUTH"));
      pass = true;
    }
    Assert.assertTrue(pass);

    // REVOKE_PERMS - deny user not owner/admin
    pass = false;
    try { svc.revokeUserPermissions(rTestUser3, systemId, owner1, testPermsREADMODIFY, rawDataEmptyJson); }
    catch (ForbiddenException e)
    {
      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_UNAUTH"));
      pass = true;
    }
    Assert.assertTrue(pass);

    // SET_CRED - deny user not owner/admin and not target user
    pass = false;
    try { svcCred.createUserCredential(rTestUser3, systemId, owner1, reqCredFake, createTmsKeysFalse, skipCredCheckTrue, rawDataEmptyJson); }
    catch (ForbiddenException e)
    {
      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_UNAUTH"));
      pass = true;
    }
    Assert.assertTrue(pass);

    // Services now allowed to modify, etc obo a user
//    pass = false;
//    try { svcCred.createUserCredential(rFilesSvcOwner1, systemId, owner1, cred0, createTmsKeysFalse, skipCredCheckTrue, rawDataEmtpyJson); }
//    catch (ForbiddenException e)
//    {
//      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_UNAUTH"));
//      pass = true;
//    }
//    Assert.assertTrue(pass);

    // REMOVE_CRED - deny user not owner/admin and not target user
    pass = false;
    try { svcCred.deleteUserCredential(rTestUser3, systemId, owner1); }
    catch (ForbiddenException e)
    {
      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_UNAUTH"));
      pass = true;
    }
    Assert.assertTrue(pass);
//    pass = false;
//    try { svcCred.deleteUserCredential(rFilesSvcOwner1, systemId, owner1); }
//    catch (ForbiddenException e)
//    {
//      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_UNAUTH"));
//      pass = true;
//    }
//    Assert.assertTrue(pass);

    // GET_CRED - deny user not owner/admin, deny owner - with special message
    pass = false;
    try { svcCred.getUserCredential(rTestUser3, systemId, owner1, null); }
    catch (ForbiddenException e)
    {
      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_UNAUTH_GETCRED"));
      pass = true;
    }
    Assert.assertTrue(pass);
    pass = false;
    try { svcCred.getUserCredential(rOwner1, systemId, owner1, null); }
    catch (ForbiddenException e)
    {
      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_UNAUTH_GETCRED"));
      pass = true;
    }
    Assert.assertTrue(pass);

    // Regular (non-admin) user should not be able to impersonate another user.
    pass = false;
    try { svc.getSystem(rTestUser1, systemId, null, false, false,
                        impersonationIdTestUser9, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse); }
    catch (ForbiddenException e)
    {
      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_UNAUTH_IMPERSONATE"));
      pass = true;
    }
    Assert.assertTrue(pass);

    // Regular (non-admin) user should not be able to set the resource tenant.
    pass = false;
    try { svc.getSystem(rTestUser1, systemId, null, false, false,
                        impersonationIdNull, sharedCtxNull, "dev2", fetchShareInfoFalse); }
    catch (ForbiddenException e)
    {
      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_UNAUTH_RESOURCETENANT"));
      pass = true;
    }
    Assert.assertTrue(pass);

    // Admin user should not be able to set the resource tenant.
    pass = false;
    try { svc.getSystem(rAdminUser, systemId, null, false, false,
                        impersonationIdNull, sharedCtxNull, "dev2", fetchShareInfoFalse); }
    catch (ForbiddenException e)
    {
      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_UNAUTH_RESOURCETENANT"));
      pass = true;
    }
    Assert.assertTrue(pass);

    // When a service impersonates another user they should be denied if that user cannot read the system.
    pass = false;
    try { svc.getSystem(rFilesSvcTestUser3, systemId, null, false, false, impersonationIdTestUser9, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse); }
    catch (ForbiddenException e)
    {
      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_UNAUTH"));
      pass = true;
    }
    Assert.assertTrue(pass);

    // User should not be able to set sharedAppCtx
    pass = false;
    try { svc.getSystem(rTestUser1, systemId, null, false, false, impersonationIdNull, sharedCtxOwner, resourceTenantNull, fetchShareInfoFalse); }
    catch (ForbiddenException e)
    {
      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_UNAUTH_SHAREDAPPCTX"));
      pass = true;
    }
    Assert.assertTrue(pass);
    // Apps service should not be able to set sharedAppCtx
    pass = false;
    try { svc.getSystem(rAppsSvcTestUser1, systemId, null, false, false, impersonationIdNull, sharedCtxOwner, resourceTenantNull, fetchShareInfoFalse); }
    catch (ForbiddenException e)
    {
      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_UNAUTH_SHAREDAPPCTX"));
      pass = true;
    }
    Assert.assertTrue(pass);
    pass = false;
    // NOTE: Check is done in api layer so currently cannot check this here.
//    // A restricted service should not be able to make a request
//    try { svc.getSystem(rRestrictedSvc, systemId, null, false, false, impersonationIdNull, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse); }
//    catch (ForbiddenException e)
//    {
//      Assert.assertTrue(e.getMessage().contains("RestrictedService"));
//      pass = true;
//    }
//    Assert.assertTrue(pass);
//    pass = false;
  }

  // Test Auth allow
  // Many cases covered during other tests
  // Test special cases here:
  //    MODIFY implies READ
  // testUser0 - no perms
  // testUser3 - READ,EXECUTE perm
  // testUser2 - MODIFY perm
  // NOTE: testUser1 is owner - all perms
  @Test
  public void testAuthAllow() throws Exception
  {
    // NOTE: By default seed data has owner as testUser1
    TSystem sys0 = systems[14];
    String sysId = sys0.getId();
    // Create system for remaining auth access tests
    Credential cred0 = fakeCredNoLoginUserMapping;
    sys0.setAuthnCredential(cred0);
    svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson);
    // Grant User1 - READ and User2 - MODIFY
    svc.grantUserPermissions(rOwner1, sysId, testUser3, testPermsREADEXECUTE, rawDataEmptyJson);
    svc.grantUserPermissions(rOwner1, sysId, testUser2, testPermsMODIFY, rawDataEmptyJson);

    // READ - allow owner, service, with READ only, with MODIFY only
    svc.getSystem(rOwner1, sysId, null, false, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    svc.getSystem(rOwner1, sysId, null, true, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    svc.getSystem(rFilesSvcOwner1, sysId, null, false, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    svc.getSystem(rTestUser3, sysId, null, false, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    svc.getSystem(rTestUser3, sysId, null, true, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    svc.getSystem(rTestUser2, sysId, null, false, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    // Files and Jobs should be allowed to impersonate user and tenant
    svc.getSystem(rFilesSvcTestUser3, sysId, null, false, false, testUser3, sharedCtxNull, tenantName, fetchShareInfoFalse);
    svc.getSystem(rJobsSvcOwner1, sysId, null, false, false, testUser3, sharedCtxNull, tenantName, fetchShareInfoFalse);
    // Apps should be allowed to impersonate user
    svc.getSystem(rAppsSvcOwner1, sysId, null, false, false, testUser3, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    // Jobs and Files should be allowed to set sharedAppCtx
    svc.getSystem(rJobsSvcOwner1, sysId, null, false, false, impersonationIdNull, sharedCtxOwner, resourceTenantNull, fetchShareInfoFalse);
    svc.getSystem(rFilesSvcTestUser3, sysId, null, false, false, impersonationIdNull, sharedCtxOwner, resourceTenantNull, fetchShareInfoFalse);

    // When a service impersonates another user it should be allowed if sharedAppCtx set to true even if normally denied.
    svc.getSystem(rFilesSvcTestUser3, sysId, null, false, false, impersonationIdTestUser9, sharedCtxOwner, resourceTenantNull, fetchShareInfoFalse);

    // When a tenant admin user impersonates another user it should be allowed for getSystem, getSystems.
    svc.getSystem(rAdminUser, sysId, null, false, false, testUser3, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    svc.getSystems(rAdminUser, searchListNull, limitNone, orderByListNull, skipZero, startAfterNull, false,
                   listTypeNull, hasCredentialsNull, fetchShareInfoFalse, testUser3);

    // Tenant admin user should be allowed all operations, including share / unshare
    svc.getSystem(rAdminUser, sysId, null, false, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    svc.getSystem(rAdminUser, sysId, null, true, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    svc.grantUserPermissions(rAdminUser, sysId, testUser2, testPermsMODIFY, rawDataEmptyJson);
    svc.deleteSystem(rAdminUser, sysId);
    svc.undeleteSystem(rAdminUser, sysId);
    svc.disableSystem(rAdminUser, sysId);
    svc.enableSystem(rAdminUser, sysId);
    SystemShare sysShare = svc.getSystemShare(rAdminUser, sysId);
    svc.shareSystem(rAdminUser, sysId, sysShare);
    svc.unshareSystem(rAdminUser, sysId, sysShare);
    svc.shareSystemPublicly(rAdminUser, sysId);
    svc.unshareSystemPublicly(rAdminUser, sysId);
  }

  // ******************************************************************
  //   Scheduler Profiles
  // ******************************************************************

  @Test
  public void testCreateSchedulerProfile() throws Exception
  {
    SchedulerProfile p0 = schedulerProfiles[0];
    svcSchedProfile.createSchedulerProfile(rTestUser2, p0);
    System.out.println("Scheduler Profile created: " + p0.getName());
    // The final profile is a little different, test it
    SchedulerProfile pFinal = schedulerProfiles[schedulerProfiles.length-1];
    svcSchedProfile.createSchedulerProfile(rTestUser2, pFinal);
    System.out.println("Scheduler Profile created: " + pFinal.getName());
  }

  @Test
  public void testGetSchedulerProfile() throws Exception
  {
    SchedulerProfile p0 = schedulerProfiles[1];
    svcSchedProfile.createSchedulerProfile(rTestUser2, p0);
    System.out.println("Scheduler Profile created: " + p0.getName());

    SchedulerProfile tmpProfile = svcSchedProfile.getSchedulerProfile(rTestUser2, p0.getName());
    Assert.assertNotNull(tmpProfile, "Retrieving scheduler profile resulted in null");
    System.out.println("Scheduler Profile retrieved: " + tmpProfile.getName());
    Assert.assertEquals(tmpProfile.getTenant(), p0.getTenant());
    Assert.assertEquals(tmpProfile.getName(), p0.getName());
    Assert.assertEquals(tmpProfile.getDescription(), p0.getDescription());
    Assert.assertEquals(tmpProfile.getOwner(), p0.getOwner());
    var tmpModLoads = tmpProfile.getModuleLoads();
    var p0ModLoads = p0.getModuleLoads();
    Assert.assertNotNull(tmpModLoads, "tmpModuleLoads was null");
    Assert.assertEquals(tmpModLoads.get(0).getModuleLoadCommand(), p0ModLoads.get(0).getModuleLoadCommand());

    Assert.assertNotNull(tmpModLoads.get(0).getModulesToLoad());
    Assert.assertEquals(tmpModLoads.get(0).getModulesToLoad().length, p0ModLoads.get(0).getModulesToLoad().length);

    Assert.assertNotNull(tmpProfile.getHiddenOptions());
    Assert.assertFalse(tmpProfile.getHiddenOptions().isEmpty());
    Assert.assertEquals(tmpProfile.getHiddenOptions().size(), p0.getHiddenOptions().size());
    Assert.assertTrue(tmpProfile.getHiddenOptions().contains(SchedulerProfile.HiddenOption.MEM));

    Assert.assertNotNull(tmpProfile.getUuid());
    Assert.assertNotNull(tmpProfile.getCreated());
    Assert.assertNotNull(tmpProfile.getUpdated());
    Assert.assertFalse(StringUtils.isBlank(tmpProfile.getUuid().toString()));
    Assert.assertFalse(StringUtils.isBlank(tmpProfile.getCreated().toString()));
    Assert.assertFalse(StringUtils.isBlank(tmpProfile.getUpdated().toString()));

    // Anyone should be able to get
    tmpProfile = svcSchedProfile.getSchedulerProfile(rTestUser1, p0.getName());
    Assert.assertNotNull(tmpProfile, "Retrieving scheduler profile resulted in null");
    System.out.println("Scheduler Profile retrieved: " + tmpProfile.getName());
    tmpProfile = svcSchedProfile.getSchedulerProfile(rTestUser2, p0.getName());
    Assert.assertNotNull(tmpProfile, "Retrieving scheduler profile resulted in null");
    System.out.println("Scheduler Profile retrieved: " + tmpProfile.getName());
    tmpProfile = svcSchedProfile.getSchedulerProfile(rAdminUser, p0.getName());
    Assert.assertNotNull(tmpProfile, "Retrieving scheduler profile resulted in null");
    System.out.println("Scheduler Profile retrieved: " + tmpProfile.getName());
    tmpProfile = svcSchedProfile.getSchedulerProfile(rFilesSvcOwner1, p0.getName());
    Assert.assertNotNull(tmpProfile, "Retrieving scheduler profile resulted in null");
    System.out.println("Scheduler Profile retrieved: " + tmpProfile.getName());
    tmpProfile = svcSchedProfile.getSchedulerProfile(rFilesSvcTestUser3, p0.getName());
    Assert.assertNotNull(tmpProfile, "Retrieving scheduler profile resulted in null");
    System.out.println("Scheduler Profile retrieved: " + tmpProfile.getName());
  }

  @Test
  public void testDeleteSchedulerProfile() throws Exception
  {
    SchedulerProfile p0 = schedulerProfiles[2];
    svcSchedProfile.createSchedulerProfile(rTestUser2, p0);
    System.out.println("Scheduler Profile created: " + p0.getName());
    svcSchedProfile.deleteSchedulerProfile(rTestUser2, p0.getName());
    Assert.assertFalse(svcSchedProfile.checkForSchedulerProfile(rTestUser2, p0.getName()),
                       "Scheduler Profile not deleted. Profile name: " + p0.getName());
    System.out.println("Scheduler Profile deleted: " + p0.getName());
  }

  @Test
  public void testGetSchedulerProfiles() throws Exception {
    SchedulerProfile p0 = schedulerProfiles[3];
    svcSchedProfile.createSchedulerProfile(rTestUser2, p0);
    System.out.println("Scheduler Profile created: " + p0.getName());
    p0 = schedulerProfiles[4];
    svcSchedProfile.createSchedulerProfile(rTestUser2, p0);
    System.out.println("Scheduler Profile created: " + p0.getName());

    List<SchedulerProfile> profiles = svcSchedProfile.getSchedulerProfiles(rTestUser2);
    Assert.assertNotNull(profiles, "getSchedulerProfiles returned null");
    Assert.assertFalse(profiles.isEmpty(), "getSchedulerProfiles returned empty list");
    var profileNamesFound = new HashSet<String>();
    for (SchedulerProfile profile : profiles)
    {
      profileNamesFound.add(profile.getName());
      System.out.println("Found item with name: " + profile.getName());
    }
    Assert.assertTrue(profileNamesFound.contains(schedulerProfiles[3].getName()),
                      "getSchedulerProfiles did not return item with name: " + schedulerProfiles[3].getName());
    Assert.assertTrue(profileNamesFound.contains(schedulerProfiles[4].getName()),
                      "getSchedulerProfiles did not return item with name: " + schedulerProfiles[4].getName());
  }

  // Test Auth denials for Scheduler Profile
  // testUser1 - not owner
  // testUser2 - owner
  @Test
  public void testAuthDenySchedulerProfile() throws Exception
  {
    SchedulerProfile p0 = schedulerProfiles[5];
    SchedulerProfile p1 = schedulerProfiles[6];
    svcSchedProfile.createSchedulerProfile(rTestUser2, p0);
    System.out.println("Scheduler Profile created: " + p0.getName());

    // CREATE - Deny user not owner/admin, deny service
    boolean pass = false;
    try { svcSchedProfile.createSchedulerProfile(rTestUser1, p1); }
    catch (ForbiddenException e)
    {
      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_PRF_UNAUTH"));
      pass = true;
    }
    Assert.assertTrue(pass);
    pass = false;
    try { svcSchedProfile.createSchedulerProfile(rFilesSvcOwner1, p1); }
    catch (ForbiddenException e)
    {
      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_PRF_UNAUTH"));
      pass = true;
    }
    Assert.assertTrue(pass);

    // DELETE - deny user not owner/admin, deny service
    pass = false;
    try { svcSchedProfile.deleteSchedulerProfile(rTestUser1, p0.getName()); }
    catch (ForbiddenException e)
    {
      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_PRF_UNAUTH"));
      pass = true;
    }
    Assert.assertTrue(pass);
    pass = false;
    try { svcSchedProfile.deleteSchedulerProfile(rFilesSvcOwner1, p0.getName()); }
    catch (ForbiddenException e)
    {
      Assert.assertTrue(e.getMessage().startsWith("SYSLIB_PRF_UNAUTH"));
      pass = true;
    }
    Assert.assertTrue(pass);
  }

  // ************************************************************************
  // *********************** Private Methods ********************************
  // ************************************************************************

  /**
   * Check common attributes after creating and retrieving a system
   * @param sys0 - Test system
   * @param tmpSys - Retrieved system
   */
  private static void checkCommonSysAttrs(TSystem sys0, TSystem tmpSys)
  {
    Assert.assertNotNull(tmpSys, "Failed to create item: " + sys0.getId());
    Assert.assertEquals(tmpSys.getId(), sys0.getId());
    Assert.assertEquals(tmpSys.getEffectiveUserId(), sys0.getEffectiveUserId());
    Assert.assertEquals(tmpSys.getRootDir(), sys0.getRootDir());
    Assert.assertEquals(tmpSys.getOwner(), sys0.getOwner());
    System.out.println("Found item: " + sys0.getId());
    compareSystems(sys0, tmpSys);
  }
  private static void checkCommonParentChildAttrs(TSystem parentSystem, TSystem childSystem) {
    Assert.assertEquals(parentSystem.getId(), childSystem.getParentId());
    compareSystems(parentSystem, childSystem);
  }

  private static void compareSystems(TSystem sys1, TSystem sys2)
  {
    Assert.assertEquals(sys2.getDescription(), sys1.getDescription());
    Assert.assertEquals(sys2.getSystemType().name(), sys1.getSystemType().name());
    Assert.assertEquals(sys2.getHost(), sys1.getHost());
    Assert.assertEquals(sys2.getDefaultAuthnMethod().name(), sys1.getDefaultAuthnMethod().name());
    Assert.assertEquals(sys2.getBucketName(), sys1.getBucketName());

    Assert.assertEquals(sys2.getPort(), sys1.getPort());
    Assert.assertEquals(sys2.isUseProxy(), sys1.isUseProxy());
    Assert.assertEquals(sys2.getProxyHost(), sys1.getProxyHost());
    Assert.assertEquals(sys2.getProxyPort(), sys1.getProxyPort());
    Assert.assertEquals(sys2.getDtnSystemId(), sys1.getDtnSystemId());
    Assert.assertEquals(sys2.getCanExec(), sys1.getCanExec());
    Assert.assertEquals(sys2.getJobWorkingDir(), sys1.getJobWorkingDir());

    Assert.assertEquals(sys2.getImportRefId(), sys1.getImportRefId());

    // Verify jobEnvVariables
    verifyKeyValuePairs(sys1.getJobEnvVariables(), sys2.getJobEnvVariables());

    Assert.assertEquals(sys2.getJobMaxJobs(), sys1.getJobMaxJobs());
    Assert.assertEquals(sys2.getJobMaxJobsPerUser(), sys1.getJobMaxJobsPerUser());
    Assert.assertEquals(sys2.getCanRunBatch(), sys1.getCanRunBatch());
    Assert.assertEquals(sys2.getMpiCmd(), sys1.getMpiCmd());
    Assert.assertEquals(sys2.getBatchScheduler(), sys1.getBatchScheduler());
    Assert.assertEquals(sys2.getBatchDefaultLogicalQueue(), sys1.getBatchDefaultLogicalQueue());
    Assert.assertEquals(sys2.getBatchSchedulerProfile(), sys1.getBatchSchedulerProfile());

    // Verify tags
    String[] origTags = sys1.getTags();
    String[] tmpTags = sys2.getTags();
    Assert.assertNotNull(origTags, "Orig Tags should not be null");
    Assert.assertNotNull(tmpTags, "Fetched Tags value should not be null");
    var tagsList = Arrays.asList(tmpTags);
    Assert.assertEquals(tmpTags.length, origTags.length, "Wrong number of tags.");
    for (String tagStr : origTags)
    {
      Assert.assertTrue(tagsList.contains(tagStr));
      System.out.println("Found tag: " + tagStr);
    }
    // Verify notes
    Assert.assertNotNull(sys1.getNotes(), "Orig Notes should not be null");
    Assert.assertNotNull(sys2.getNotes(), "Fetched Notes should not be null");
    System.out.println("Found notes: " + sys1.getNotes());
    JsonObject tmpObj = (JsonObject) sys2.getNotes();
    JsonObject origNotes = (JsonObject) sys1.getNotes();
    Assert.assertTrue(tmpObj.has("project"));
    String projStr = origNotes.get("project").getAsString();
    Assert.assertEquals(tmpObj.get("project").getAsString(), projStr);
    Assert.assertTrue(tmpObj.has("testdata"));
    String testdataStr = origNotes.get("testdata").getAsString();
    Assert.assertEquals(tmpObj.get("testdata").getAsString(), testdataStr);

    // Verify jobRuntimes
    List<JobRuntime> origRuntimes = sys1.getJobRuntimes();
    List<JobRuntime> jobRuntimes = sys2.getJobRuntimes();
    Assert.assertNotNull(origRuntimes, "Orig Runtimes was null");
    Assert.assertNotNull(jobRuntimes, "Fetched Runtimes was null");
    Assert.assertEquals(jobRuntimes.size(), origRuntimes.size());
    var runtimeVersionsFound = new ArrayList<String>();
    for (JobRuntime runtimeFound : jobRuntimes) {runtimeVersionsFound.add(runtimeFound.getVersion());}
    for (JobRuntime runtimeSeedItem : origRuntimes)
    {
      Assert.assertTrue(runtimeVersionsFound.contains(runtimeSeedItem.getVersion()),
              "List of jobRuntimes did not contain a runtime with version: " + runtimeSeedItem.getVersion());
    }

    // Verify logicalQueues
    List<LogicalQueue> origLogicalQueues = sys1.getBatchLogicalQueues();
    List<LogicalQueue> logicalQueues = sys2.getBatchLogicalQueues();
    Assert.assertNotNull(origLogicalQueues, "Orig LogicalQueues was null");
    Assert.assertNotNull(logicalQueues, "Fetched LogicalQueues was null");
    Assert.assertEquals(logicalQueues.size(), origLogicalQueues.size());
    var logicalQueueNamesFound = new ArrayList<String>();
    for (LogicalQueue logicalQueueFound : logicalQueues) {logicalQueueNamesFound.add(logicalQueueFound.getName());}
    for (LogicalQueue logicalQueueSeedItem : origLogicalQueues)
    {
      Assert.assertTrue(logicalQueueNamesFound.contains(logicalQueueSeedItem.getName()),
              "List of logicalQueues did not contain a logicalQueue with name: " + logicalQueueSeedItem.getName());
    }

    // Verify capabilities
    List<Capability> origCaps = sys1.getJobCapabilities();
    List<Capability> jobCaps = sys2.getJobCapabilities();
    Assert.assertNotNull(origCaps, "Orig Caps was null");
    Assert.assertNotNull(jobCaps, "Fetched Caps was null");
    Assert.assertEquals(jobCaps.size(), origCaps.size());
    var capNamesFound = new ArrayList<String>();
    for (Capability capFound : jobCaps) {capNamesFound.add(capFound.getName());}
    for (Capability capSeedItem : origCaps)
    {
      Assert.assertTrue(capNamesFound.contains(capSeedItem.getName()),
              "List of capabilities did not contain a capability named: " + capSeedItem.getName());
    }

    Assert.assertNotNull(sys2.getCreated(), "Fetched created timestamp should not be null");
    Assert.assertNotNull(sys2.getUpdated(), "Fetched updated timestamp should not be null");
  }

  // Test retrieving a system history
  @Test
  public void testGetSystemHistory() throws Exception
  {
    TSystem sys0 = systems[26];
    Credential cred0 = fakeCredNoLoginUserMapping;
    sys0.setAuthnCredential(cred0);
    svc.createSystem(rOwner1, sys0, skipCredCheckTrue, rawDataEmptyJson);
    
    // Test retrieval using specified authn method
    List<SystemHistoryItem> systemHistory = svc.getSystemHistory(rOwner1, sys0.getId());
    
    System.out.println("Found item: " + sys0.getId());
    // Verify system history fields
    Assert.assertEquals(systemHistory.size(), 1);
    for (SystemHistoryItem item:systemHistory)
    {
      Assert.assertNotNull(item.getJwtTenant(), "Fetched API Tenant should not be null");
      Assert.assertNotNull(item.getJwtTenant(), "Fetched API User should not be null");
      Assert.assertNotNull(item.getOboTenant(), "Fetched OBO Tenant should not be null");
      Assert.assertNotNull(item.getOboUser(), "Fetched OBO User should not be null");
      Assert.assertEquals(item.getOperation(), SystemOperation.create);
      Assert.assertNotNull(item.getDescription(), "Fetched Json should not be null");
      Assert.assertNotNull(item.getCreated(), "Fetched created timestamp should not be null");
    }
  }
  
  // Test system history when there are multiple updates
  @Test
  public void testGetSystemHistoryMultipleUpdates() throws Exception
  {
    TSystem sys0 = systems[27];
    String sysId = sys0.getId();
    ResourceRequestUser ownerUser = rTestUser2;
    Credential cred0 = fakeCredNoLoginUserMapping;
    sys0.setAuthnCredential(cred0);
    sys0.setOwner(testUser2);
    sys0.setJobRuntimes(jobRuntimes1);
    sys0.setBatchLogicalQueues(logicalQueueList1);
    sys0.setJobCapabilities(capList1);
    // Create systems - history record 1
    svc.createSystem(ownerUser, sys0, skipCredCheckTrue, rawDataEmptyJson);
    TSystem tmpSys = svc.getSystem(ownerUser, sysId, null, false, false, null, sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    // Get last updated timestamp
    LocalDateTime updated = LocalDateTime.ofInstant(tmpSys.getUpdated(), ZoneOffset.UTC);
    String updatedStr1 = TapisUtils.getSQLStringFromUTCTime(updated);
    // Pause briefly to make sure updated timestamp changes for patch
    Thread.sleep(300);
    // Disable - record 2
    svc.disableSystem(ownerUser, sysId);
    // Enable - record 3
    svc.enableSystem(ownerUser, sysId);
    // Patch - record 4
    // Create patchSystem where all updatable attributes are changed
    String rawDataPatch = "{\"testUpdate\": \"1-patch1\"}";
    PatchSystem patchSystemFull = IntegrationUtils.makePatchSystemFull(testKey, sysId);
    svc.patchSystem(ownerUser, sysId, patchSystemFull, rawDataPatch);
    // Put - record 5
    String rawDataPut = "{\"testPut\": \"1-put1\"}";
    TSystem putSystem = IntegrationUtils.makePutSystemFull(testKey, tmpSys);
    // Update a few values to make sure we have changes
    putSystem.setDescription(description3);
    putSystem.setJobMaxJobs(jobMaxJobs3);
    putSystem.setTags(tags3);
    putSystem.setJobEnvVariables(jobEnvVariables3);
    svc.putSystem(ownerUser, putSystem, skipCredCheckTrue, rawDataPut);
    // Delete - record 6
    svc.deleteSystem(ownerUser, sysId);

    // Test retrieval of history
    List<SystemHistoryItem> systemHistory = svc.getSystemHistory(ownerUser, sysId);
    Assert.assertNotNull(systemHistory);

    System.out.println("Found item: " + sysId);
    // Retrieve and display history for manual checking of system history records
    displaySystemHistory(ownerUser, sysId);

    svc.undeleteSystem(ownerUser, sysId);
    Assert.assertEquals(systemHistory.size(), 6);
  }
  
  // Test retrieving system sharing information
  // System owned by testuser5, shared with testuser4
  @Test
  public void testShareSystem() throws Exception
  {
    TSystem sys0 = systems[29];
    String sysId = sys0.getId();
    sys0.setOwner(testUser5);
    svc.createSystem(rTestUser5, sys0, skipCredCheckTrue, rawDataEmptyJson);
    
    // **************************  Create and share system  ***************************
    //  Create a SystemShare from the json 
   SystemShare systemShare;
   String testUserName = testUser4;
   String rawDataShare = "{\"users\": [\"" + testUserName + "\"]}";
   Set<String> testUserList = new HashSet<String>(1);
   testUserList.add(testUserName);
   systemShare = TapisGsonUtils.getGson().fromJson(rawDataShare, SystemShare.class);
   
   // Service call
   svc.shareSystem(rTestUser5, sysId, systemShare);
   
   // Test retrieval using specified authn method
   SystemShare systemShareTest = svc.getSystemShare(rTestUser5, sysId);
   System.out.println("Found share for system: " + sysId);

   // Verify system share fields
   Assert.assertNotNull(systemShareTest, "System Share information found.");
   Assert.assertEquals(systemShareTest.getUserList(), testUserList);
   // Retrieve users, test user is on the list
   boolean userFound = false;
   for (var user : systemShareTest.getUserList()) {
     if (user.equals(testUserName)) { userFound = true; }
     System.out.printf("Shared with userName: %s%n", user);
   }
   Assert.assertTrue(userFound);  
   
   // **************************  Unsharing system  ***************************
   
   // Service call
   svc.unshareSystem(rTestUser5, sysId, systemShare);
   
   // Test retrieval using specified authn method
   systemShareTest = svc.getSystemShare(rTestUser5, sysId);
   System.out.println("Found share for system: " + sysId);

   // Verify system share fields
   Assert.assertNotNull(systemShareTest, "System Share information found.");
   // Retrieve users, test user is not on the list
   userFound = false;
   for (var user : systemShareTest.getUserList()) {
     if (user.equals(testUserName)) { userFound = true; }
     System.out.printf("userName: %s%n", user);
   }
   Assert.assertFalse(userFound);  

   // **************************  Sharing system publicly  ***************************
   // Service call
   svc.shareSystemPublicly(rTestUser5, sysId);
   
   // Test retrieval using specified authn method
   systemShareTest = svc.getSystemShare(rTestUser5, sysId);
   System.out.println("Found item: " + sysId);

   // Verify system share fields
   Assert.assertNotNull(systemShareTest, "System Share information found.");
   Assert.assertTrue(systemShareTest.isPublic());

   // Verify that isPublic field is set correctly when fetching system.
    TSystem tmpSys = svc.getSystem(rTestUser5, sysId, null, false, false,
                      null, sharedCtxNull, resourceTenantNull, fetchShareInfoTrue);
    Assert.assertTrue(tmpSys.isPublic());

    // **************************  Unsharing system publicly  ***************************
   // Service call
   svc.unshareSystemPublicly(rTestUser5, sysId);
   
   // Test retrieval using specified authn method
   systemShareTest = svc.getSystemShare(rTestUser5, sysId);
   System.out.println("Found share for system: " + sysId);

   // Verify system share fields
   Assert.assertNotNull(systemShareTest, "System Share information found.");
   Assert.assertFalse(systemShareTest.isPublic());

    // Verify that isPublic field is set correctly when fetching system
    tmpSys = svc.getSystem(rTestUser5, sysId, null, false, false, null,
                           sharedCtxNull, resourceTenantNull, fetchShareInfoTrue);
    Assert.assertFalse(tmpSys.isPublic());
  }

  @Test
  public void testChildSystemBasics() throws TapisException, TapisClientException {
    // create a system that does not allow child systems
    TSystem parentSystem_noChildren = makeParentSystem();
    parentSystem_noChildren.setAllowChildren(false);
    TSystem createdParent = svc.createSystem(rParentChild1, parentSystem_noChildren, skipCredCheckTrue, rawDataEmptyJson);
    Assert.assertFalse(createdParent.isAllowChildren());

    // test that create child system fails
    String notAllowedMsg = null;
    try {
      svc.createChildSystem(rParentChild1, createdParent.getId(), "testChild", "unitTestUser", "/", null, true, rawDataEmptyJson);
    } catch (IllegalStateException ex) {
      notAllowedMsg = ex.getMessage();
    }

    // create a system that does not allow child systems
    TSystem parentSystem = makeParentSystem();
    createdParent = svc.createSystem(rParentChild1, parentSystem, skipCredCheckTrue, rawDataEmptyJson);
    Assert.assertTrue(createdParent.isAllowChildren());

    String childId = sysNamePrefix + "_childSystem";
    String childEffectiveUserId = "unitTestUser";
    String childRootDir = "/childRoot";
    TSystem createdChild = svc.createChildSystem(rParentChild1, createdParent.getId(), childId, childEffectiveUserId, childRootDir, null, true, rawDataEmptyJson);
    Assert.assertEquals(createdChild.getParentId(), createdParent.getId());
    Assert.assertEquals(createdChild.getId(), childId);
    Assert.assertEquals(createdChild.getEffectiveUserId(), childEffectiveUserId);
    Assert.assertEquals(createdChild.getRootDir(), childRootDir);
    Assert.assertEquals(createdChild.getOwner(), rParentChild1.getOboUserId());
    checkCommonParentChildAttrs(createdParent, createdChild);

    // delete system
    Assert.assertTrue(svc.checkForSystem(rParentChild1, childId));
    int deletes = svc.deleteSystem(rParentChild1, childId);
    Assert.assertEquals(deletes, 1);
    Assert.assertFalse(svc.checkForSystem(rParentChild1, childId));

    // now create a child system with no id, and assert id is assigned
    TSystem defaultIdChild = svc.createChildSystem(rParentChild1, createdParent.getId(), null, childEffectiveUserId, childRootDir, null, true, rawDataEmptyJson);
    Assert.assertEquals(defaultIdChild.getParentId(), createdParent.getId());
    Assert.assertEquals(defaultIdChild.getId(), createdParent.getId() +  "-" + parentChild1);
    Assert.assertEquals(defaultIdChild.getEffectiveUserId(), childEffectiveUserId);
    Assert.assertEquals(defaultIdChild.getRootDir(), childRootDir);
    Assert.assertEquals(defaultIdChild.getOwner(), parentChild1);
    checkCommonParentChildAttrs(createdParent, defaultIdChild);

    // test patching a child system
    String patchedEffectiveId = "newTestOwner";
    JsonObject patchSystemJson = new JsonObject();
    patchSystemJson.addProperty("effectiveUserId", patchedEffectiveId);
    svc.patchSystem(rParentChild1, defaultIdChild.getId(),
            TapisGsonUtils.getGson().fromJson(patchSystemJson, PatchSystem.class), rawDataEmptyJson);
    TSystem patchedSystem = svc.getSystem(rParentChild1, defaultIdChild.getId(), null, false,
            false, null, null, null, fetchShareInfoFalse);
    Assert.assertEquals(patchedSystem.getEffectiveUserId(), patchedEffectiveId);
  }

  @Test
  public void testParentUpdatesAllChildren() throws TapisException, TapisClientException {
    // create a system that does not allow child systems
    TSystem parentSystem = makeParentSystem();
    TSystem createdParent = svc.createSystem(rParentChild1, parentSystem, skipCredCheckTrue, rawDataEmptyJson);
    Assert.assertTrue(createdParent.isAllowChildren());

    String childEffectiveUserId = "unitTestUser";
    String childRootDir = "/childRoot";
    TSystem child1 = svc.createChildSystem(rParentChild1, createdParent.getId(), sysNamePrefix + "_childId1", childEffectiveUserId, childRootDir, null, true, rawDataEmptyJson);
    TSystem child2 = svc.createChildSystem(rParentChild1, createdParent.getId(), sysNamePrefix + "_childId2", childEffectiveUserId, childRootDir, null, true, rawDataEmptyJson);
    TSystem child3 = svc.createChildSystem(rParentChild1, createdParent.getId(), sysNamePrefix + "_childId3", childEffectiveUserId, childRootDir, null, true, rawDataEmptyJson);

    checkCommonParentChildAttrs(createdParent, child1);
    checkCommonParentChildAttrs(createdParent, child2);
    checkCommonParentChildAttrs(createdParent, child3);

    JsonObject patchSystemJson = new JsonObject();
    patchSystemJson.addProperty("description", "This is a new description");
    patchSystemJson.addProperty("port", 12345);
    patchSystemJson.addProperty("host", "unittest.tacc.utexas.edu");

    svc.patchSystem(rParentChild1, parentSystem.getId(),
            TapisGsonUtils.getGson().fromJson(patchSystemJson, PatchSystem.class), rawDataEmptyJson);

    // reread the parent and all children
    TSystem patchedSystem = svc.getSystem(rParentChild1, parentSystem.getId(), null, false,
            false, null, null, null, fetchShareInfoFalse);
    child1 = svc.getSystem(rParentChild1, child1.getId(), null, false, false,
            null, null, null, fetchShareInfoFalse);
    child2 = svc.getSystem(rParentChild1, child2.getId(), null, false, false,
            null, null, null, fetchShareInfoFalse);
    child3 = svc.getSystem(rParentChild1, child3.getId(), null, false, false,
            null, null, null, fetchShareInfoFalse);

    // make sure children were updated when parent was updated.
    checkCommonParentChildAttrs(patchedSystem, child1);
    checkCommonParentChildAttrs(patchedSystem, child2);
    checkCommonParentChildAttrs(patchedSystem, child3);
  }

  @Test
  public void testChangeChildOwner() throws TapisException, TapisClientException {
    // create a system that does not allow child systems
    TSystem parentSystem = makeParentSystem();
    TSystem createdParent = svc.createSystem(rParentChild1, parentSystem, skipCredCheckTrue, rawDataEmptyJson);
    Assert.assertTrue(createdParent.isAllowChildren());
    Set<Permission> permissions = new HashSet<Permission>();
    permissions.add(Permission.READ);
    svc.grantUserPermissions(rParentChild1, parentSystem.getId(), parentChild2, permissions, rawDataEmptyJson);

    String childEffectiveUserId = "unitTestUser";
    String childRootDir = "/childRoot";
    String childSysId = sysNamePrefix + "_childSys-" + UUID.randomUUID().toString();
    TSystem child1 = svc.createChildSystem(rParentChild2, createdParent.getId(), childSysId, childEffectiveUserId,
            childRootDir, null, true, rawDataEmptyJson);
    Assert.assertEquals(child1.getOwner(), parentChild2);

    svc.grantUserPermissions(rParentChild1, parentSystem.getId(), parentChild3, permissions, rawDataEmptyJson);
    svc.changeSystemOwner(rParentChild2, child1.getId(), parentChild3);
    TSystem changedOwnerChild = svc.getSystem(rParentChild3, child1.getId(), null, false,
            false, null, null, null, fetchShareInfoFalse);
    Assert.assertEquals(changedOwnerChild.getOwner(), parentChild3);
  }

  @Test(expectedExceptions = ForbiddenException.class)
  public void testChangeChildOwnerWithoutPermissionFails() throws TapisException, TapisClientException {
    TSystem parentSystem = makeParentSystem();
    TSystem createdParent = svc.createSystem(rParentChild1, parentSystem, skipCredCheckTrue, rawDataEmptyJson);
    Assert.assertTrue(createdParent.isAllowChildren());

    String childEffectiveUserId = "unitTestUser";
    String childRootDir = "/childRoot";
    String childSysId = sysNamePrefix + "_childSys-" + UUID.randomUUID().toString();
    TSystem child1 = svc.createChildSystem(rParentChild1, createdParent.getId(), childSysId, childEffectiveUserId, childRootDir, null, true, rawDataEmptyJson);

    Assert.assertEquals(child1.getOwner(), parentChild1);
    svc.changeSystemOwner(rParentChild2, child1.getId(), parentChild3);
  }

  @Test
  public void testEnableAndDisableChild() throws TapisException, TapisClientException {
    TSystem parentSystem = makeParentSystem();
    TSystem createdParent = svc.createSystem(rParentChild1, parentSystem, skipCredCheckTrue, rawDataEmptyJson);
    Assert.assertTrue(createdParent.isAllowChildren());
    Set<Permission> permissions = new HashSet<Permission>();

    String childEffectiveUserId = "unitTestUser";
    String childRootDir = "/childRoot";
    String childSysId = sysNamePrefix + "_childSys-" + UUID.randomUUID().toString();
    TSystem createdChild = svc.createChildSystem(rParentChild1, createdParent.getId(), childSysId, childEffectiveUserId, childRootDir, null, true, rawDataEmptyJson);
    Assert.assertEquals(createdChild.getId(), childSysId);

    TSystem retrievedChild = svc.getSystem(rParentChild1, childSysId, null, false,
            false, null, null, null, fetchShareInfoFalse);
    Assert.assertTrue(retrievedChild.isEnabled());
    svc.disableSystem(rParentChild1, childSysId);
    retrievedChild = svc.getSystem(rParentChild1, childSysId, null, false, false,
            null, null, null, fetchShareInfoFalse);
    Assert.assertFalse(retrievedChild.isEnabled());
    svc.enableSystem(rParentChild1, childSysId);
    retrievedChild = svc.getSystem(rParentChild1, childSysId, null, false, false,
            null, null, null, fetchShareInfoFalse);
    Assert.assertTrue(retrievedChild.isEnabled());
  }


  @Test(expectedExceptions = ForbiddenException.class)
  public void testCreateChildWithoutPermisssionFails() throws TapisException, TapisClientException {
    TSystem parentSystem = makeParentSystem();
    TSystem createdParent = svc.createSystem(rParentChild1, parentSystem, skipCredCheckTrue, rawDataEmptyJson);
    Assert.assertTrue(createdParent.isAllowChildren());

    // update system to allow children
    String childEffectiveUserId = "unitTestUser";
    String childRootDir = "/childRoot";
    String childSysId = sysNamePrefix + "_childSys-" + UUID.randomUUID().toString();
    svc.createChildSystem(rParentChild2, createdParent.getId(), childSysId, childEffectiveUserId, childRootDir, null, true, rawDataEmptyJson);
  }

  @Test
  public void testUnlinkChildren() throws TapisException, TapisClientException {
    // create a parent with 4 children
    TSystem parentSystem = makeParentSystem();
    TSystem createdParent = svc.createSystem(rParentChild1, parentSystem, skipCredCheckTrue, rawDataEmptyJson);
    Assert.assertTrue(createdParent.isAllowChildren());
    List<String> childIds = new ArrayList<>();

    for(int i=0;i<4;i++) {
      String childEffectiveUserId = "unitTestUser";
      String childRootDir = "/childRoot";
      String childSysId = sysNamePrefix + "_childSys-" + UUID.randomUUID().toString();
      childIds.add(childSysId);
      TSystem createdChild = svc.createChildSystem(rParentChild1, createdParent.getId(), childSysId, childEffectiveUserId, childRootDir, null, true, rawDataEmptyJson);
      Assert.assertEquals(createdChild.getId(), childSysId);
      Assert.assertEquals(createdChild.getParentId(), createdParent.getId());
    }

    // unlinkFromParent
    Assert.assertEquals(svc.unlinkFromParent(rParentChild1, childIds.get(2)), 1);

    List<TSystem>  childSystems = svc.getSystems(rParentChild1, Arrays.asList("parentId.eq." + createdParent.getId()),
            -1, null, 0, null, false, null, hasCredentialsNull, fetchShareInfoFalse, impersonationIdNull);
    Assert.assertEquals(childSystems.size(), 3);

    TSystem unlinkedChild = svc.getSystem(rParentChild1, childIds.get(2), null, false,
            false, null, null, null, fetchShareInfoFalse);
    Assert.assertNull(unlinkedChild.getParentId());


    // unlinkChild
    Assert.assertEquals(svc.unlinkChildren(rParentChild1, createdParent.getId(), Arrays.asList(childIds.get(3))), 1);
    childSystems = svc.getSystems(rParentChild1, Arrays.asList("parentId.eq." + createdParent.getId()), -1,
            null, 0, null, false, null, hasCredentialsNull, fetchShareInfoFalse, impersonationIdNull);
    Assert.assertEquals(childSystems.size(), 2);

    unlinkedChild = svc.getSystem(rParentChild1, childIds.get(3), null, false, false,
            null, null, null, fetchShareInfoFalse);
    Assert.assertNull(unlinkedChild.getParentId());

    // add 2 more children
    for(int i=0;i<2;i++) {
      String childEffectiveUserId = "unitTestUser";
      String childRootDir = "/childRoot";
      String childSysId = sysNamePrefix + "_childSys-" + UUID.randomUUID().toString();
      TSystem createdChild = svc.createChildSystem(rParentChild1, createdParent.getId(), childSysId, childEffectiveUserId, childRootDir, null, true, rawDataEmptyJson);
      Assert.assertEquals(createdChild.getId(), childSysId);
      Assert.assertEquals(createdChild.getParentId(), createdParent.getId());
    }

    // unlinkAllChildren
    Assert.assertEquals(svc.unlinkAllChildren(rParentChild1, createdParent.getId()), 4);
    childSystems = svc.getSystems(rParentChild1, Arrays.asList("parentId.eq." + createdParent.getId()), -1,
            null, 0, null, false, null, hasCredentialsNull, fetchShareInfoFalse, impersonationIdNull);
    Assert.assertEquals(childSystems.size(), 0);
  }

  // ************************************************************************
  // **************************  Private Methods  ***************************
  // ************************************************************************

  // Retrieve and display history for manual checking of system history records
 private void displaySystemHistory(ResourceRequestUser rUser, String systemId) throws TapisException, TapisClientException
 {
   // Retrieve and display history for manual checking of display
   List<SystemHistoryItem> systemHistory = svc.getSystemHistory(rUser, systemId);
   Assert.assertNotNull(systemHistory);
   System.out.println("===============================================================================");
   System.out.printf("History for system: %s Number of history records: %d%n", systemId, systemHistory.size());
   for (int i=0; i < systemHistory.size(); i++)
   {
     System.out.println("-------------------------------------------");
     System.out.printf("Record # %d%n", i+1);
     System.out.println("-------------------------------------------");
     SystemHistoryItem item = systemHistory.get(i);
     System.out.printf("apiTenant: %s%n", item.getJwtTenant());
     System.out.printf("apiUser: %s%n", item.getJwtUser());
     System.out.printf("oboTenant: %s%n", item.getOboTenant());
     System.out.printf("oboUser: %s%n", item.getOboUser());
     System.out.printf("operation: %s%n", item.getOperation());
     System.out.printf("created: %s%n", item.getCreated());
     System.out.printf("Description:%n%s%n", item.getDescription());
   }
 }

  // Check password and effective user as part of credentials check
  // Argument "user" is only used for logging.
  private void checkCredPasswordAndEffectiveUser(TSystem sys, String password, String user, String effUser)
  {
    Credential cred = sys.getAuthnCredential();
    Assert.assertNotNull(cred, "AuthnCredential should not be null for user: " + user);
    Assert.assertEquals(cred.getAuthnMethod(), AuthnMethod.PASSWORD, "Retrieved authnMethod incorrect");
    Assert.assertNotNull(cred.getPassword(), "AuthnCredential password should not be null for user: " + user);
    Assert.assertEquals(cred.getPassword(), password, "Retrieved password incorrect");
    Assert.assertEquals(sys.getEffectiveUserId(), effUser, "Incorrect effectiveUserId");
  }

  private String getParentSysName(int num) {
    return sysNamePrefix + "_parentSystem_" + num;
  }

  private synchronized TSystem makeParentSystem() {
    // Suffix which should be unique for each system within each integration test
    TSystem system;
    String indexString = "parentSys" + parentSystems.size();
    String name = getParentSysName(parentSystems.size());
    String hostName = "host" + indexString + ".test.org";
    // Constructor initializes all attributes except for JobCapabilities and Credential
    system = new TSystem(-1, tenantName, name, description1 + indexString, TSystem.SystemType.LINUX, null,
            hostName, isEnabledTrue, effectiveUserId1 + indexString, prot1.getAuthnMethod(), "bucket" + indexString, "/root" + indexString,
            prot1.getPort(), prot1.isUseProxy(), prot1.getProxyHost(), prot1.getProxyPort(),
            null,
            canExecTrue, jobRuntimes1, "jobWorkDir" + indexString, jobEnvVariables1, jobMaxJobs1, jobMaxJobsPerUser1,
            canRunBatchTrue, enableCmdPrefixTrue, mpiCmd1, batchScheduler1, logicalQueueList1, queueA1.getName(),
            batchSchedulerProfile1, capList1, tags1, notes1, importRefId1, uuidNull, isDeletedFalse,
            allowChildrenTrue, parentIdNull, createdNull, updatedNull);
    system.setJobRuntimes(jobRuntimes1);
    system.setBatchLogicalQueues(logicalQueueList1);
    system.setJobCapabilities(capList1);
    parentSystems.add(system);
    return system;
  }

  private void testResolveRootDir(TSystem sys0, String loginUser, Credential cred0, String testRootDir, String resultRootDir)
          throws TapisException, TapisClientException
  {
    sys0.setHost(TAPIS_TEST_HOST_IP);
    sys0.setEffectiveUserId(loginUser);
    sys0.setDefaultAuthnMethod(AuthnMethod.PASSWORD);
    sys0.setAuthnCredential(cred0);
    sys0.setRootDir(testRootDir);

    // Create the system. Fetch it. Validate rootDir
    svc.createSystem(rOwner1, sys0, skipCredCheckFalse, rawDataEmptyJson);
    TSystem tmpSys = svc.getSystem(rOwner1, sys0.getId(), null, false, false, null,
                                   sharedCtxNull, resourceTenantNull, fetchShareInfoFalse);
    System.out.println(String.format("Resolved rootDir: System:%s testRootDir: %s resolvedRootDir: %s", sys0.getId(), testRootDir, tmpSys.getRootDir()));
    // Update rootDir to match expected result, then use common method for validating attributes
    sys0.setRootDir(resultRootDir);
    checkCommonSysAttrs(sys0, tmpSys);
  }

  /*
   * Read in a key from a resource file that is on the class path
   */
  private String readKeyFromFile(String localTestFileDir, String fileName)
  {
    StringBuilder sb = new StringBuilder();
    String resourcePath = String.format("%s/%s", localTestFileDir, fileName);
    File inputFile = new File(resourcePath);
    try (InputStream inStream = new FileInputStream(inputFile))
    {
      assertNotNull(inStream, "InputStream was null for path: " + resourcePath);
      try (BufferedReader r = new BufferedReader(new InputStreamReader(inStream)))
      {
        String l;
        while ((l = r.readLine()) != null) sb.append(l).append("\n");
      }
    }
    catch (FileNotFoundException e)
    {
      Assert.fail("File not found: " + resourcePath);
    }
    catch (IOException e)
    {
      Assert.fail("IOException reading resource file: " + resourcePath + " Error: " + e.getMessage());
    }
    return sb.toString();
  }

  /*
   * Test ssh key-pair
   */
  private void runSSHKeyTest(String prvKeyFile, String localTestFileDir, String loginUser, TSystem sys) throws TapisException
  {
    String pubKeyFile = String.format("%s.pub", prvKeyFile);
    String pubKeyStr = readKeyFromFile(localTestFileDir, pubKeyFile);
    String prvKeyStr = readKeyFromFile(localTestFileDir, prvKeyFile);
    // Create the credential object
    Credential credToCheck = new Credential(AuthnMethod.PKI_KEYS, loginUser, null, prvKeyStr, pubKeyStr,
            null, null, null, null, null, null,
            null, null, null, null);
    // Check the credential
    Credential retCred = credUtils.verifyCredentials(rOwner1, sys, credToCheck, loginUser, AuthnMethod.PKI_KEYS);
    Assert.assertNotNull(retCred, "Returned verified credential was null for keyType: " + prvKeyFile);
    Assert.assertEquals(retCred.getValidationResult(), Boolean.TRUE,
            "Credential failed to validate for keyType: " + prvKeyFile + " Error: " + retCred.getValidationMsg());
  }
}
