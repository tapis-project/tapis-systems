package edu.utexas.tacc.tapis.systems.service;

import java.io.IOException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.inject.Inject;
import javax.ws.rs.BadRequestException;
import javax.ws.rs.NotAuthorizedException;
import javax.ws.rs.NotFoundException;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.core.Response;

import org.apache.commons.lang3.EnumUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Strings;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import okhttp3.Call;
import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.S3Exception;
import com.google.gson.JsonObject;
import edu.utexas.tacc.tapis.client.shared.exceptions.TapisClientException;
import edu.utexas.tacc.tapis.security.client.gen.model.SkSecret;
import edu.utexas.tacc.tapis.security.client.gen.model.SkSecretVersionMetadata;
import edu.utexas.tacc.tapis.security.client.model.KeyType;
import edu.utexas.tacc.tapis.security.client.model.SKSecretMetaParms;
import edu.utexas.tacc.tapis.security.client.model.SKSecretReadParms;
import edu.utexas.tacc.tapis.security.client.model.SKSecretWriteParms;
import edu.utexas.tacc.tapis.security.client.model.SecretType;
import edu.utexas.tacc.tapis.shared.exceptions.TapisException;
import edu.utexas.tacc.tapis.shared.exceptions.TapisSecurityException;
import edu.utexas.tacc.tapis.shared.exceptions.recoverable.TapisSSHAuthException;
import edu.utexas.tacc.tapis.shared.exceptions.runtime.TapisRuntimeException;
import edu.utexas.tacc.tapis.shared.s3.S3Connection;
import edu.utexas.tacc.tapis.shared.security.TenantManager;
import edu.utexas.tacc.tapis.shared.ssh.apache.SSHConnection;
import edu.utexas.tacc.tapis.shared.utils.PathUtils;
import edu.utexas.tacc.tapis.shared.utils.TapisGsonUtils;
import edu.utexas.tacc.tapis.shared.utils.TapisUtils;
import edu.utexas.tacc.tapis.sharedapi.security.ResourceRequestUser;
import edu.utexas.tacc.tapis.systems.client.gen.model.AuthnEnum;
import edu.utexas.tacc.tapis.systems.config.RuntimeParameters;
import edu.utexas.tacc.tapis.systems.dao.SystemsDao;
import edu.utexas.tacc.tapis.systems.model.CredentialInfo.SyncStatus;
import edu.utexas.tacc.tapis.systems.model.TSystem.AuthnMethod;
import edu.utexas.tacc.tapis.systems.model.TSystem.SystemOperation;
import edu.utexas.tacc.tapis.systems.model.TSystem.SystemType;
import edu.utexas.tacc.tapis.systems.utils.LibUtils;
import edu.utexas.tacc.tapis.tenants.client.gen.model.Tenant;
import edu.utexas.tacc.tapis.systems.model.*;

import static edu.utexas.tacc.tapis.systems.model.TSystem.APIUSERID_VAR;
import static edu.utexas.tacc.tapis.systems.model.Credential.SK_KEY_ACCESS_KEY;
import static edu.utexas.tacc.tapis.systems.model.Credential.SK_KEY_ACCESS_SECRET;
import static edu.utexas.tacc.tapis.systems.model.Credential.SK_KEY_ACCESS_TOKEN;
import static edu.utexas.tacc.tapis.systems.model.Credential.SK_KEY_PASSWORD;
import static edu.utexas.tacc.tapis.systems.model.Credential.SK_KEY_PRIVATE_KEY;
import static edu.utexas.tacc.tapis.systems.model.Credential.SK_KEY_PUBLIC_KEY;
import static edu.utexas.tacc.tapis.systems.model.Credential.SK_KEY_REFRESH_TOKEN;
import static edu.utexas.tacc.tapis.systems.model.Credential.SK_KEY_TMS_FINGERPRINT;
import static edu.utexas.tacc.tapis.systems.model.Credential.SK_KEY_TMS_PRIVATE_KEY;
import static edu.utexas.tacc.tapis.systems.model.Credential.SK_KEY_TMS_PUBLIC_KEY;
import static edu.utexas.tacc.tapis.systems.model.Credential.TOP_LEVEL_SECRET_NAME;
import static edu.utexas.tacc.tapis.systems.model.Credential.SECRETS_MASK;
import static edu.utexas.tacc.tapis.systems.service.SystemsServiceImpl.*;

/*
   Utility class containing Tapis credential related methods needed by the
   service implementation and maintenance task.
 */
public class CredUtils
{
  /* ********************************************************************** */
  /*                               Constants                                */
  /* ********************************************************************** */
  // Local logger.
  private static final Logger log = LoggerFactory.getLogger(CredUtils.class);

  // NotAuthorizedException requires a Challenge, although it serves no purpose here.
  private static final String NO_CHALLENGE = "NoChallenge";
  // String used to detect that credentials are the problem when creating an SSH connection
  private static final String NO_MORE_AUTH_METHODS = "No more authentication methods available";

  public static final String TMS_CREATEKEYS_ENDPOINT = "v1/tms/pubkeys/creds";
  public static final String TMS_GETPUBKEY_ENDPOINT = "v1/tms/pubkeys/creds/retrieve";
  public static final String TMS_KEY_TYPE_RSA = "rsa";
  public static final String TMS_KEY_TYPE_ED25519 = "ed25519";
  public static final String TMS_LEGACY_RESOURCE_PROVIDER = "tacc";

  // ************************************************************************
  // *********************** Fields *****************************************
  // ************************************************************************

  // Http client used to call TMS server
  private static final OkHttpClient httpClient = new OkHttpClient();

  // TMS server configuration
  public static boolean tmsEnabled = false;
  private static String tmsServerUrl;
  private static String tmsServerReqUrl;
  private static String tmsLegacyClientId;
  private static String tmsLegacyClientSecret;

  // Use HK2 to inject singletons
  @Inject
  private SystemsDao dao;
  @Inject
  private SysUtils sysUtils;

  // Wrapper for TmsKeys info.
  public record TmsKeys(String privateKey, String publicKey, String fingerprint, String tmsLoginUser) {}

  // Wrapper for TmsRequest info used when creating a key pair
  public record TmsRequest(String tms_identity, String rp_id, String rp_account, String host, String host_account,
                           String key_type, int num_uses, int ttl_minutes) {}

  /* **************************************************************************** */
  /*                                Public Methods                                */
  /* **************************************************************************** */

  /*
   * Validate credential info provided as part of a user request.
   *  Throws a BadRequestException for invalid data
   * This routine checks (in this order):
   *   - LoginUser field should not be provided for system with static effective user.
   *   - For static effUser the credTargetUser must be the same as the current effUser defined for the system
   *   - If TMS keys requested call validateTmsConfig:
   *   - If createTmsKeys false then defaultAuthnMethod for system should not be TMS
   * This method is called when a user:
   *   - Registers credentials using endpoint /v3/systems/credential/<sysId>/user/<userName>
   *   - Provides credentials when creating a system using endpoint /v3/systems
   *   - Generates GLOBUS credentials using endpoint systems /v3/systems/credential/<sysId>/user/<userName>/globus ...
   */
  public static void validateCreateCredReq(ResourceRequestUser rUser, TSystem sys, Credential cred, String credTargetUser,
                                    boolean isStaticEffUser, boolean createTmsKeys, ReqCreateCredential reqCreateCred)
      throws TapisException
  {
    String sysEffUser = sys.getEffectiveUserId();
    String sysId = sys.getId();
    String msg;
    // LoginUser field should not be provided if the system has a static effective user.
    // This is because the static effective user is already a LoginUser for the system,
    // and there is no need to map a static effective user to a login user again.
    checkCredentialForInvalidLoginUser(rUser, sys, cred, isStaticEffUser);

    // For a static effUser, the credTargetUser must be the same as the current effUser defined for the system
    if (isStaticEffUser && !sysEffUser.equals(credTargetUser))
    {
      msg = LibUtils.getMsgAuth("SYSLIB_CRED_CREATE_STATIC_MISMATCH", rUser, sysId, sysEffUser, credTargetUser);
      log.warn(msg);
      throw new BadRequestException(msg);
    }

    // If TMS keys requested check config. After this call we know tms attributes are available.
    if (createTmsKeys) validateTmsConfig(rUser, sys, cred, reqCreateCred, isStaticEffUser);

    // If createTmsKeys is false and defaultAuthnMethod for system is TMS then it is an error.
    if (!createTmsKeys && AuthnMethod.TMS_KEYS.equals(sys.getDefaultAuthnMethod()))
    {
      msg = LibUtils.getMsgAuth("SYSLIB_CRED_TMS_KEYS_BAD_ARG", rUser, sysId);
      throw new BadRequestException(msg);
    }
  }

  /*
   * Update CredentialInfo record to COMPLETED
   * Check that transition from current status to COMPLETED is allowed.
   */
  public CredentialInfo updateCredInfoToCompleted(ResourceRequestUser rUser, CredentialInfo credInfo)
  {
    String opName = "updateCredInfoToCompleted";
    SyncStatus oldSyncStatus = credInfo.getSyncStatus();
    SyncStatus newSyncStatus = SyncStatus.COMPLETED;
    log.trace(LibUtils.getMsgAuth("SYSLIB_CREDINFO_STAT_CHANGE", rUser, credInfo.getTenant(), credInfo.getSystemId(),
            credInfo.getTapisUser(), credInfo.getHostLoginUser(), credInfo.isStatic(), oldSyncStatus, newSyncStatus, opName));

    // Validate transition from current state to new state
    CredInfoFSM.checkForAllowedTransition(rUser, oldSyncStatus, newSyncStatus);

    // Update CredInfo attributes, including reset of Failure info.
    credInfo.setSyncFailCount(0);
    credInfo.setSyncFailMessage("");
    credInfo.setSyncFailed(null);
    LocalDateTime updated = TapisUtils.getUTCTimeNow();
    credInfo.setSyncStatus(newSyncStatus);
    credInfo.setUpdated(updated.toInstant(ZoneOffset.UTC));
    // Persist the update
    dao.updateCredInfoRecord(credInfo, updated);
    return credInfo;
  }

  /*
   * Update CredentialInfo status. Use this for most updates of status so status transition is validated.
   * NOTE Other methods that update status and check transition: updateCredInfoToCompleted, updateCredInfoToFailed
   * If old and new status are the same then it is a NO-OP, simply return.
   *
   * The provided credInfo object is updated and returned.
   *
   * Other syncStatus and updated timestamp, other attributes are not changed.
   * Check that transition from current status to new status is allowed.
   */
  public CredentialInfo updateCredInfoStatus(ResourceRequestUser rUser, CredentialInfo credInfo, SyncStatus newSyncStatus, String opName)
  {
    SyncStatus oldSyncStatus = credInfo.getSyncStatus();
    if (oldSyncStatus.equals(newSyncStatus)) return credInfo;

    log.trace(LibUtils.getMsgAuth("SYSLIB_CREDINFO_STAT_CHANGE", rUser, credInfo.getTenant(), credInfo.getSystemId(),
            credInfo.getTapisUser(), credInfo.getHostLoginUser(), credInfo.isStatic(), oldSyncStatus, newSyncStatus, opName));

    // Validate transition from current state to new state
    CredInfoFSM.checkForAllowedTransition(rUser, oldSyncStatus, newSyncStatus);
    // Update CredInfo attributes
    LocalDateTime updated = TapisUtils.getUTCTimeNow();
    credInfo.setUpdated(updated.toInstant(ZoneOffset.UTC));
    credInfo.setSyncStatus(newSyncStatus);
    // Persist the update
    dao.updateCredInfoStatus(credInfo, newSyncStatus, updated);
    return credInfo;
  }

  /* **************************************************************************** */
  /*                                Package-Private Methods                       */
  /* **************************************************************************** */

  /*
   * Check to see if TMS is configured. Set flag.
   */
  static void initTmsConfiguration()
  {
    RuntimeParameters runtimeParms = RuntimeParameters.getInstance();
    tmsEnabled = runtimeParms.getTmsEnalbed();
    tmsServerUrl = runtimeParms.getTmsServerUrl();
    tmsLegacyClientId = runtimeParms.getTmsClientId();
    tmsLegacyClientSecret = runtimeParms.getTmsClientSecret();
    if (tmsLegacyClientSecret !=null) tmsLegacyClientSecret = tmsLegacyClientSecret.trim();
    // If enabled, do some validation of config
    if (tmsEnabled)
    {
      // Check that URL at least has a chance of working
      if (!Strings.CI.startsWith(tmsServerUrl, "http"))
      {
        System.out.println(LibUtils.getMsg("SYSLIB_INIT_TMS_URL_ERR", tmsServerUrl));
        tmsEnabled = false;
      }
      // Check that secret is configured
      if (StringUtils.isBlank(tmsLegacyClientSecret))
      {
        System.out.println(LibUtils.getMsg("SYSLIB_INIT_TMS_SECRET_ERR"));
        tmsEnabled = false;
      }
    }
    // String to log for secret, if it is set log the first and last 3 characters of the string
    String tmsClientSecretMasked = "";
    if (!StringUtils.isBlank(tmsLegacyClientSecret))
    {
      // Secret is set.
      int secretLen = tmsLegacyClientSecret.length();
      // Make sure we have enough characters so we mask at least a few characters
      if (secretLen > 10)
      {
        tmsClientSecretMasked =
              String.format("%s***%s", tmsLegacyClientSecret.substring(0, 3), tmsLegacyClientSecret.substring(secretLen - 3));
      }
      else tmsClientSecretMasked = SECRETS_MASK;
    }
    tmsServerReqUrl = String.format("%s/%s", tmsServerUrl, TMS_CREATEKEYS_ENDPOINT);
    // Log final result
    System.out.println(LibUtils.getMsg("SYSLIB_INIT_TMS_CFG", tmsEnabled, tmsServerUrl, tmsLegacyClientId,
          tmsClientSecretMasked));
  }

  /**
   * Get credential for given system, target user and authentication method
   * <p>
   * If the *effectiveUserId* for the system is dynamic (i.e. equal to *${apiUserId}*) then *credTargetUser* is
   * interpreted as a Tapis user. Note that their may me a mapping of the Tapis user to a host *loginUser*.
   * <p>
   * If the *effectiveUserId* for the system is static (i.e. not *${apiUserId}*) then *credTargetUser* is interpreted
   * as the host *loginUser* that is used when accessing the host.
   * <p>
   * Another way to view static vs dynamic secrets in SK:
   *   If effUsr is static, then secrets stored using the "static" path in SK and static string used to build the path.
   *   If effUsr is dynamic, then secrets stored using the "dynamic" path in SK and a Tapis user
   *      (oboUser or impersonationId) used to build the path.
   * <p>
   * Desired authentication method may be specified using query parameter authnMethod=<method>. If desired
   * authentication method not specified then credentials for the system's default authentication method are returned.
   * <p>
   * The result includes the attribute *authnMethod* indicating the authentication method associated with
   * the returned credentials.
   *
   * @param rUser - ResourceRequestUser containing tenant, user and request info
   * @param system - Tapis system
   * @param credTargetUser - Target user for operation. May be Tapis user or host user
   * @param authnMethod - (optional) return credentials for specified authn method instead of default authn method
   * @return populated instance or null if not found.
   */
  Credential getCredentialForUser(ResourceRequestUser rUser, TSystem system, String credTargetUser, AuthnMethod authnMethod)
  {
    String systemId = system.getId();
    // Set flag indicating if effectiveUserId is static
    boolean isStaticEffectiveUser = !system.getEffectiveUserId().equals(APIUSERID_VAR);

    // If authnMethod not passed in fill in with default from system
    if (authnMethod == null)
    {
      AuthnMethod defaultAuthnMethod= dao.getSystemDefaultAuthnMethod(rUser.getOboTenantId(), systemId);
      if (defaultAuthnMethod == null)
      {
        String msg = LibUtils.getMsgAuth(NOT_FOUND, rUser, systemId);
        log.info(msg);
        throw new NotFoundException(msg);
      }
      authnMethod = defaultAuthnMethod;
    }
    return getCredential(rUser, system, credTargetUser, authnMethod, isStaticEffectiveUser, null);
  }

  /**
   * NOTE: This method only used by the register credentials endpoint, never by the system create endpoint.
   *    It is only called by credSvcImpl.createUserCredential, which in turn is only called by CredentialResource (and tests)
   * Store or update credential for given system and target user.
   * Optionally verify the credential. If verification fails, credentials are not registered.
   * Return null if skipping cred check, else return checked credential with validation result set
   * NOTE that credential is returned even if invalid. Caller must check Credential.getValidationResult()
   * ----
   * NOTE Return null if we skip cred check.
   * ----
   * Path to secrets in SK depend on whether effUser type is dynamic or static
   * ----
   * If the *effectiveUserId* for the system is dynamic (i.e. equal to *${apiUserId}*) then *credTargetUser* is interpreted
   * as a Tapis user and the Credential may contain the optional attribute *loginUser* which will be used to map the
   * Tapis user to a username to be used when accessing the system. If the login user is not provided then there is
   * no mapping and the Tapis user is always used when accessing the system.
   * Note that what we call the Tapis user comes from the username claim in the Tapis JWT.
   * ----
   * If the *effectiveUserId* for the system is static (i.e. not *${apiUserId}*) then *credTargetUser* is interpreted
   * as the login user to be used when accessing the host.
   * ----
   * A CredentialInfo record is created and persisted, unless skipCheck=false and the verification fails.
   * ----
   * If createTmsKeys is true then the tenant must support TMS and the system must:
   *    - be of type LINUX
   *    - have a dynamic effectiveUserId (for security reasons)
   *    - NOT have a loginUser mapping (for security reasons)
   *    - include a resource provider if tmsMode=ExplicitTrust
   *    - include a resource provider account
   * Some of these restrictions are for security reasons. Without these restrictions anyone could create a TMS-enabled
   *   system and login to a TMS-enabled host as someone other than their Tapis user id.
   * ----
   * If createTmsKeys is false and defaultAuthnMethod for system is TMS then it is an error.
   *
   * @param rUser - ResourceRequestUser containing tenant, user and request info
   * @param sysId - Tapis system Id
   * @param credTargetUser - Target user for operation
   * @param reqCreateCred - Request object provided with credential details
   * @param createTmsKeys - Indicates if TMS keys should be created and stored
   * @param skipCheck - Indicates if cred check should happen (for LINUX, S3)
   * @param rawData - Client provided text used to create the credential - secrets should be scrubbed. Saved in update record.
   * @return null if skipping credCheck, else checked credential with validation result set
   * @throws TapisException - for Tapis related exceptions
   */
  // NOTE only called during CredentialResource.createCred flow
  Credential createCredentialForUser(ResourceRequestUser rUser, String sysId, String credTargetUser,
                            ReqCreateCredential reqCreateCred, boolean createTmsKeys, boolean skipCheck, String rawData)
          throws TapisException
  {
    SystemOperation op = SystemOperation.setCred;
    Credential retCred; // Unless skipping credCheck, the full Credential that is returned, including TMS keys if generated.
    String msg;

    // For convenience and clarity use a simple wrapper method to construct a Credential from the incoming request obj.
    // This should not be the returned credential.
    Credential cred = buildCred(reqCreateCred);
    // Extract some attributes for convenience and clarity
    String credLoginUserMapping = cred.getLoginUser(); // Host login mapping from provided credential
    String oboTenant = rUser.getOboTenantId();
    String tmsLoginUser = null;

    // We will need some info from the system, so fetch it now.
    TSystem system = dao.getSystem(rUser.getOboTenantId(), sysId);
    // If system does not exist or has been deleted then throw an exception
    if (system == null)
    {
       msg = LibUtils.getMsgAuth(NOT_FOUND, rUser, sysId);
      log.info(msg);
      throw new NotFoundException(msg);
    }
    // for convenience and clarity
    SystemType sysType = system.getSystemType();
    AuthnMethod sysAuthnMethod = system.getDefaultAuthnMethod();
    String sysEffUserUnresolved = system.getEffectiveUserId(); // NOTE: We used dao call, not resolved
    String sysHost = system.getHost();

    // Determine the effectiveUser type, either static or dynamic
    // Secrets get stored on different paths based on this
    boolean isStaticEffectiveUser = !sysEffUserUnresolved.equals(APIUSERID_VAR);

    // Validate credential info provided as part of a user request.
    validateCreateCredReq(rUser, system, cred, credTargetUser, isStaticEffectiveUser, createTmsKeys, reqCreateCred);
    // If TMS keys requested check that system allows for it, create the keys and add the keys to the Credential
    // Note that we must create the keys in the TMS server before verifying the credentials.
    if (createTmsKeys)
    {

      // Call TMS to create the keypair and fingerprint
      TmsKeys tmsKeys = createTmsKeys(rUser, system, credTargetUser, reqCreateCred);
      tmsLoginUser = tmsKeys.tmsLoginUser;
      // Add TMS keys info to the full credential
      retCred = new Credential(cred.getAuthnMethod(), cred.getLoginUser(), cred.getPassword(), cred.getPrivateKey(),
                               cred.getPublicKey(), cred.getAccessKey(), cred.getAccessSecret(),
                               cred.getAccessToken(), cred.getRefreshToken(), cred.getCertificate(),
                               tmsKeys.privateKey, tmsKeys.publicKey, tmsKeys.fingerprint,
                               cred.getTmsResourceProvider(), cred.getTmsResourceProviderAccount());
    }
    else
    {
      // No TMS keys, create the retCred based on the credential passed in
      retCred = new Credential(cred.getAuthnMethod(), cred.getLoginUser(), cred.getPassword(), cred.getPrivateKey(),
                               cred.getPublicKey(), cred.getAccessKey(), cred.getAccessSecret(), cred.getAccessToken(),
                               cred.getRefreshToken(), cred.getCertificate(), cred.getTmsPrivateKey(),
                               cred.getTmsPublicKey(), cred.getTmsFingerprint(),
                               cred.getTmsResourceProvider(), cred.getTmsResourceProviderAccount());
    }

    // Determine the host login user, i.e. the resolved effectiveUserId
    String hostLoginUserAtCredCreate =
            determineHostLoginUserAtCredCreate(oboTenant, sysId, credTargetUser, credLoginUserMapping,
                                               tmsLoginUser, createTmsKeys, isStaticEffectiveUser);
    // There are other checks for missing hostLoginUser. This is a good backup check in case the code changes.
    // If missing it is a hard error.
    if (StringUtils.isBlank(hostLoginUserAtCredCreate)) throw new IllegalArgumentException(LibUtils.getMsgAuth("SYSLIB_NULL_INPUT_HOST_LOGIN", rUser));

    // Skip check if not LINUX or S3
    if (!skipCheck && (!SystemType.LINUX.equals(sysType) && !SystemType.S3.equals(sysType)))
    {
      skipCheck = true;
      log.warn(LibUtils.getMsgAuth("SYSLIB_CRED_VERIFY_SKIP", rUser, sysId, sysType, sysHost, hostLoginUserAtCredCreate, sysAuthnMethod));
    }

    // ---------------- Verify credentials ------------------------
    // If not skipping credential validation then do it now
    if (!skipCheck)
    {
      // When creating a cred requesting user does not specify authMethod, so use the one from the system.
      retCred = verifyCredentials(rUser, system, retCred, hostLoginUserAtCredCreate, sysAuthnMethod);
      // If call returns null credential or null validation result then something went very wrong.
      if (retCred == null || retCred.getValidationResult() == null)
      {
        msg = LibUtils.getMsgAuth("SYSLIB_CRED_VERIFY_ERROR", rUser, sysId, sysType, sysHost,
                                  hostLoginUserAtCredCreate, sysAuthnMethod);
        throw new WebApplicationException(msg);
      }
      // Check result. If validation failed return now.
      if (Boolean.FALSE.equals(retCred.getValidationResult())) return retCred;
    }

    // Create credential. Create or update SK records and CredentialInfo record
    // If this throws an exception we do not try to rollback. Attempting to track which secrets
    //   have been changed and reverting seems fraught with peril and not a good ROI.
    createCredential(rUser, retCred, system, credTargetUser, isStaticEffectiveUser, hostLoginUserAtCredCreate, skipCheck,
                 createTmsKeys, cred.getTmsResourceProvider(), cred.getTmsResourceProviderAccount(), tmsLoginUser, op);

    // Construct Json string representing the update, with actual secrets masked out
    Credential maskedCredential = Credential.createMaskedCredential(retCred);
    // Get a complete and succinct description of the update.
    String changeDescription = LibUtils.getChangeDescriptionCredCreate(sysId, credTargetUser, skipCheck, maskedCredential);
    // Create a record of the update
    dao.addUpdateRecord(rUser, sysId, op, changeDescription, rawData);

    if (skipCheck) return null;
    else return retCred;
  }

  /**
   * Check user credential using given authnMethod or system default authnMethod.
   * <p>
   * Secret path depends on whether effUser type is dynamic or static
   * <p>
   * If the *effectiveUserId* for the system is dynamic (i.e. equal to *${apiUserId}*) then *credTargetUser* is interpreted
   * as a Tapis user.
   * If the *effectiveUserId* for the system is static (i.e. not *${apiUserId}*) then *credTargetUser* is interpreted
   * as the login user to be used when accessing the host.
   *
   * @param rUser - ResourceRequestUser containing tenant, user and request info
   * @param system - Tapis system
   * @param credTargetUser - Target user for operation
   * @param authnMethod - (optional) check credentials for specified authn method instead of default authn method
   * @return Checked credential with validation result set
   */
  Credential checkCredentialForUser(ResourceRequestUser rUser, TSystem system, String credTargetUser,
                                    AuthnMethod authnMethod, SystemOperation op)
  {
    String oboTenant = rUser.getOboTenantId();
    String systemId = system.getId();

    // Determine the effectiveUser type, either static or dynamic
    // Secrets get stored on different paths based on this
    boolean isStaticEffectiveUser = !system.getEffectiveUserId().equals(APIUSERID_VAR);

    // If authnMethod not passed in fill in with default from system
    if (authnMethod == null)
    {
      AuthnMethod defaultAuthnMethod= dao.getSystemDefaultAuthnMethod(oboTenant, systemId);
      if (defaultAuthnMethod == null)
        throw new IllegalStateException(LibUtils.getMsgAuth("SYSLIB_AUTHN_METHOD_NOT_FOUND", rUser, systemId));
      authnMethod = defaultAuthnMethod;
    }

    // ---------------- Fetch credentials ------------------------
    // Use private internal method instead of public API to skip auth and other checks not needed here.
    Credential cred = getCredential(rUser, system, credTargetUser, authnMethod, isStaticEffectiveUser, null);
    // If no credentials then we cannot check, treat it as an error
    if (cred == null)
    {
      String msg = LibUtils.getMsgAuth("SYSLIB_CRED_NOT_FOUND", rUser, op.name(), systemId, system.getSystemType(),
              credTargetUser, authnMethod.name());
      log.info(msg);
      throw new NotAuthorizedException(msg, NO_CHALLENGE);
    }
    // ---------------- Verify credentials using defaultAuthnMethod --------------------
    // Determine hostLoginUser. Note that this is not the normal case. We are being given a target user for checking.
    // The target user might be a Tapis user (dynamic case) or a specific static effUser which could be different
    //   from the current static effUser defined for a system.
    String hostLoginUser;
    //  If static use targetUser, else dynamic so use call to resolveEffUsr
    if (isStaticEffectiveUser)
    {
      hostLoginUser = credTargetUser;
    }
    else
    {
      // Dynamic eff user, there may be a mapping. Note that targetUser is interpreted as a Tapis user.
      hostLoginUser = sysUtils.resolveEffectiveUserId(system, credTargetUser);
    }
    // Check credentials
    return verifyCredentials(rUser, system, cred, hostLoginUser, authnMethod);
  }

  /**
   * Delete credential for given system and user
   * Remove SK records and CredentialInfo record
   * @param rUser - ResourceRequestUser containing tenant, user and request info
   * @param system Tapis system
   * @param credTargetUser - Target user for operation
   */
  int deleteCredentialForUser(ResourceRequestUser rUser, TSystem system, String credTargetUser, SystemOperation op)
  {
    String systemId = system.getId();
    boolean isStaticEffectiveUser = !system.getEffectiveUserId().equals(APIUSERID_VAR);

    // Delete credential
    // If this throws an exception we do not try to rollback. Attempting to track which secrets
    //   have been changed and reverting seems fraught with peril and not a good ROI.

    // Remove SK records and CredentialInfo record
    int changeCount = deleteCredential(rUser, system, credTargetUser, isStaticEffectiveUser, op);

    // Get a complete and succinct description of the update.
    String changeDescription = LibUtils.getChangeDescriptionCredDelete(systemId, credTargetUser);
    // Create a record of the update
    dao.addUpdateRecord(rUser, systemId, op, changeDescription, null);
    return changeCount;
  }

  /**
   * Delete all credentials for given system and user.
   * Remove SK secrets and CredInfo records
   * NOTE: May not need to be synchronized but currently only called by hardDelete which is only used during testing.
   * @param rUser - ResourceRequestUser containing tenant, user and request info
   * @param system Tapis system
   * @param op operation
   */
  synchronized void deleteAllCredentialsForSystem(ResourceRequestUser rUser, TSystem system, SystemOperation op)
  {
    // Get all CredInfo records associated with the system. This gives a full list of registered credentials.
    List<CredentialInfo> ciList = dao.getCredInfoRecordsForSystem(system.getTenant(), system.getId());
    // For each record remove all SK secrets and the CredInfo record.
    for (CredentialInfo credInfo : ciList)
    {
      deleteCredential(rUser, system, credInfo.getCredTargetUser(), credInfo.isStatic(), op);
    }
  }

  /**
   * Verify that hostLoginUser can connect to the system using provided credentials and authnMethod
   * May be called during sysCreate, credCreate. Always called during credVerify.
   * <p>
   * NOTE that credential returned even if invalid. Caller must check Credential.getValidationResult()
   * <p>
   * TSystem, credential and hostLoginUser must be provided. If authnMethod not provided it is taken from the System.
   *
   * @param rUser - ResourceRequestUser containing tenant, user and request info
   * @param tSystem1 - the TSystem to check
   * @param cred - credentials to check
   * @param hostLoginUser - username for connection
   * @param authnMethod - AuthnMethod to verify
   * @throws IllegalStateException - if credentials not verified
   */
  Credential verifyCredentials(ResourceRequestUser rUser, TSystem tSystem1, Credential cred, String hostLoginUser,
                               AuthnMethod authnMethod)
  {
    String opName = "verifyCredentials";
    // We must have the system and credentials to check.
    if (rUser == null) throw new IllegalArgumentException(LibUtils.getMsg("SYSLIB_NULL_INPUT_AUTHUSR"));
    if (tSystem1 == null) throw new IllegalArgumentException(LibUtils.getMsgAuth("SYSLIB_NULL_INPUT_SYSTEM", rUser));
    if (cred == null) throw new IllegalArgumentException(LibUtils.getMsgAuth("SYSLIB_NULL_INPUT_CRED1", rUser));
    if (StringUtils.isBlank(hostLoginUser)) throw new IllegalArgumentException(LibUtils.getMsgAuth("SYSLIB_NULL_INPUT_HOST_LOGIN", rUser));

    // If authnMethod not passed in fill in with default from system.
    if (authnMethod == null) authnMethod = tSystem1.getDefaultAuthnMethod();
    // Should always have an authnMethod by now, but just in case
    if (authnMethod == null) throw new IllegalArgumentException(LibUtils.getMsgAuth("SYSLIB_NULL_INPUT_CRED2", rUser));

    SystemType systemType = tSystem1.getSystemType();
    String systemId = tSystem1.getId();

    // Make sure it is supported for the system type
    if (SystemType.GLOBUS.equals(systemType) || SystemType.IRODS.equals(systemType))
    {
      // Not supported. Return now.
      String msg = LibUtils.getMsgAuth("SYSLIB_CRED_NOT_SUPPORTED", rUser, systemId, systemType, hostLoginUser, authnMethod);
      log.info(msg);
      return new Credential(cred.getAuthnMethod(), cred.getLoginUser(), cred.getPassword(), cred.getPrivateKey(),
              cred.getPublicKey(), cred.getAccessKey(), cred.getAccessSecret(), cred.getAccessToken(), cred.getRefreshToken(),
              cred.getCertificate(), cred.getTmsPrivateKey(), cred.getTmsPublicKey(), cred.getTmsFingerprint(),
              cred.getTmsResourceProvider(), cred.getTmsResourceProviderAccount(), Boolean.FALSE, msg);
    }
    return verifyConnection(rUser, opName, tSystem1, authnMethod, cred, hostLoginUser);
  }

  /**
   * Reject the LoginUser field for a static effective user.
   * LoginUser field should not be provided in the credential if the system was created with a static effective user.
   * This is because the static effective user is already a LoginUser for the system,
   * and there is no need to map a static effective user to another user. Allowing this would be misleading.
   * There are 2 cases:
   *    1. a credential is being created for a system that was created with a static effective user; Or,
   *    2. a system is being created with a static effective user and a credential.
   *
   * @param rUser - ResourceRequestUser containing tenant, user and request info
   * @param sys - the TSystem to check
   * @param cred - credentials to check
   */
  static void checkCredentialForInvalidLoginUser(ResourceRequestUser rUser, TSystem sys, Credential cred, boolean isStatic)
  {
    if (isStatic && cred != null && !StringUtils.isBlank(cred.getLoginUser()))
    {
      String msg = LibUtils.getMsgAuth("SYSLIB_CRED_INVALID_LOGINUSER", rUser, sys.getId());
      log.warn(msg);
      throw new IllegalArgumentException(msg);
    }
  }

  /* NOTE: Method used for endpoints: createCred flow, createSystem, generateGlobusTokens
   * Write credentials to SK and create or update the CredentialInfo in DB.
   * If operation is not System.create then record update in SYSTEMS_UPDATE table
   *
   * Return the CredInfo record resulting from the update.
   *
   * CredUtils.validateCreateCredReq() should be called before calling this method.
   *
   * No checks are done for incoming arguments (except hostLoginUser) and the system must exist
   *
   * Note that this method contains a synchronized block.
   * Synchronizing this is a potential bottleneck, but we do not expect that much activity around updating credentials.
   */
  CredentialInfo createCredential(ResourceRequestUser rUser, Credential credential, TSystem sys, String credTargetUser,
                                  boolean isStatic, String hostLoginUser, boolean skipCredCheck, boolean createTmsKeys,
                                  String tmsRP, String tmsRPAccount, String tmsLoginUser, SystemOperation op)
  {
    // There are other checks for missing hostLoginUser. This is a good backup check in case the code changes.
    // If missing it is a hard error.
    if (StringUtils.isBlank(hostLoginUser)) throw new IllegalArgumentException(LibUtils.getMsgAuth("SYSLIB_NULL_INPUT_HOST_LOGIN", rUser));
    String credLoginUserMapping = credential.getLoginUser();

    // For CredentialInfo record, if static then tapisUser is sys owner, if dynamic then tapisUser is targetUser
    // NOTE: targetUser is never from loginUserMapping.
    String tapisUser = isStatic ? sys.getOwner() : credTargetUser;

    // Use a synchronized block for the update operation.
    // This is basically the equivalent of a selectForUpdate DB type operation.
    // Note that this also synchronizes SK operations, which is good. Before this, concurrent SK operations were possible.
    CredentialInfo credInfo;
    synchronized (CredUtils.class)
    {
      // 1. Create/update CredInfo record to status PENDING
      // Construct a credInfo record to be used for create/update.
      credInfo = new CredentialInfo(sys.getSeqId(), sys.getTenant(), sys.getId(), tapisUser, isStatic, hostLoginUser,
                                    credLoginUserMapping, tmsLoginUser, tmsRP, tmsRPAccount, SyncStatus.PENDING);
      // Now determine if we already have a record.
      CredentialInfo credInfoDB = dao.getCredInfo(sys.getTenant(), sys.getId(), tapisUser, isStatic);
      if (credInfoDB == null)
      {
        // Record does not already exist, create it with status of PENDING
        if (createTmsKeys)
        {
          credInfo = new CredentialInfo(sys.getSeqId(), sys.getTenant(), sys.getId(), tapisUser, isStatic, hostLoginUser,
                           credLoginUserMapping, tmsLoginUser, tmsRP, tmsRPAccount, SyncStatus.PENDING);

        }
        credInfo = dao.createCredInfo(rUser, credInfo);
      }
      else
      {
        // Already exists, set status to PENDING and update record.
        updateCredInfoStatus(rUser, credInfoDB, SyncStatus.PENDING, op.name());
        // Must update entire record, not just status. Otherwise, could lose updated loginUserMapping info passed in
        //   as part of Credential.
        dao.updateCredInfoRecord(credInfo, null);
      }

      // 2. Update status to IN_PROGRESS.
      credInfo = updateCredInfoStatus(rUser, credInfo, SyncStatus.IN_PROGRESS, op.name());

      // 3. Sync. Write secrets to SK and read from SK
      try
      {
        credInfo = writeAndSyncCredInfoToSK(rUser, credential, credInfo, sys, credTargetUser, isStatic);
      }
      catch (TapisSecurityException tse)
      {
        // Issue with SK. Not much we can do.
        // Log error, update the credInfo record to FAILED and throw a runtime exception.
        String msg = LibUtils.getMsgAuth("SYSLIB_CREDINFO_SYNC_FAIL", rUser, credInfo.getTenant(), credInfo.getSystemId(),
                                         credInfo.getTapisUser(), credInfo.isStatic(), credInfo.getSyncFailCount()+1,
                                         tse.getMessage(), op.name());
        log.error(msg);
        // Update the credInfo record to FAILED.
        updateCredInfoToFailed(rUser, credInfo, tse.getMessage());
        throw new TapisRuntimeException(tse);
      }

      // 4. Update the credInfo record to COMPLETED. Also updates DB.
      credInfo = updateCredInfoToCompleted(rUser, credInfo);
    }

    // If it is not a system create, then record the update
    if (!SystemOperation.create.equals(op))
    {
      // Construct Json string representing the update, with actual secrets masked out
      Credential maskedCredential = Credential.createMaskedCredential(credential);
      // Get a complete and succinct description of the update.
      String changeDescription = LibUtils.getChangeDescriptionCredCreate(sys.getId(), credTargetUser, skipCredCheck,
                                                                         maskedCredential);
      // Create a record of the update
      String rawUpdateData = null;
      dao.addUpdateRecord(rUser, sys.getId(), op, changeDescription, rawUpdateData);
    }
    // Log successful update
    String msg = LibUtils.getMsgAuth("SYSLIB_CREDINFO_SYNC_OK", rUser, credInfo.getTenant(), credInfo.getSystemId(),
                                     credInfo.getTapisUser(), credInfo.isStatic());
    log.debug(msg);
    return credInfo;
  }

  /*
   * Delete a credential.
   * Remove SK records and CredentialInfo DB record.
   * If records do not exist that is OK.
   * No checks are done for incoming arguments and the system must exist
   *
   * Note that this method contains a synchronized block.
   * Synchronizing this is a potential bottleneck, but we do not expect that much activity around updating credentials.
   */
  int deleteCredential(ResourceRequestUser rUser, TSystem sys, String credTargetUser, boolean isStatic, SystemOperation op)
  {
    String oboUser = rUser.getOboUserId();
    String sysId = sys.getId();
    String sysTenant = sys.getTenant();
    int changeCount;
    // If static then tapisUser is oboUser, if dynamic then tapisUser is targetUser
    String tapisUser = isStatic ? oboUser : credTargetUser;

    // Use a synchronized block for the update operation.
    // This is basically the equivalent of a selectForUpdate DB type operation.
    // Note that this also synchronizes SK operations, which is good. Before this, multiple concurrent SK operations
    // were possible.
    synchronized (CredUtils.class)
    {
      CredentialInfo credInfoDB = null;
      try
      {
        // Get CredInfo record from DB. If not there that is OK.
        credInfoDB = dao.getCredInfo(sys.getTenant(), sys.getId(), tapisUser, isStatic);
        // Remove secrets from SK
        changeCount = removeSKSecrets(rUser, sys, credTargetUser, isStatic);
        // Remove CredInfo record from DB
        dao.deleteCredInfo(sysTenant, sysId, tapisUser, isStatic);
        // We want to make sure we always have at least one record for the system, for the owner.
        // So in case we just removed the owner record create it now.
        createCredInfoForOwnerAsNeeded(rUser, sys, isStatic, op.name());
      }
      catch (TapisSecurityException tse)
      {
        // Issue with SK. Not much we can do.
        // Log error, update the credInfo record to FAILED and throw a runtime exception.
        int syncFailCount = credInfoDB == null ? -1 : credInfoDB.getSyncFailCount() + 1;
        String msg = LibUtils.getMsgAuth("SYSLIB_CREDINFO_SYNC_FAIL", rUser, sysTenant, sysId, tapisUser, isStatic,
                                         syncFailCount, tse.getMessage(), op.name());
        log.error(msg);
        // If credInfo record exists update sync status to FAILED.
        if (credInfoDB != null) { updateCredInfoToFailed(rUser, credInfoDB, tse.getMessage()); }
        throw new TapisRuntimeException(tse);
      }
    }
    // Log successful update
    String msg = LibUtils.getMsgAuth("SYSLIB_CREDINFO_DEL", rUser, sysTenant, sysId, tapisUser, isStatic);
    log.debug(msg);
    return changeCount;
  }

  /*
   * Get a credential given system, targetUser, isStatic and authnMethod
   * No checks are done for incoming arguments and the system must exist
   * resourceTenant used when a service is calling as itself and needs to specify the tenant for the resource
   */
  Credential getCredential(ResourceRequestUser rUser, TSystem system, String credTargetUser,
                           AuthnMethod authnMethod, boolean isStaticEffectiveUser, String resourceTenant)
  {
    String oboTenant = StringUtils.isBlank(resourceTenant) ? rUser.getOboTenantId() : resourceTenant;
    String oboUser = rUser.getOboUserId();
    String systemId = system.getId();

    // If authnMethod not passed in fill in with default from system
    if (authnMethod == null) authnMethod = system.getDefaultAuthnMethod();

    /*
     * When the Systems service calls SK to read secrets it calls with a JWT as itself,
     *   jwtTenantId = admin tenant (Site Tenant Admin)
     *   jwtUserId = TapisConstants.SERVICE_NAME_SYSTEMS ("systems")
     *   and AccountType = TapisThreadContext.AccountType.service
     *
     * For Systems the secret needs to be scoped by the tenant associated with the system,
     *   the system id, the target user (i.e. the user associated with the secret) and
     *   whether the effectiveUserId is static or dynamic.
     *   This provides for separate namespaces for the two cases, so there will be no conflict if a static
     *      user and dynamic (i.e. ${apiUserId}) user happen to have the same value.
     * The target user may be a Tapis user or login user associated with the host.
     * Secrets for a system follow the format
     *   secret/tapis/tenant/<tenant_id>/<system_id>/user/<static|dynamic>/<target_user>/<key_type>/S1
     * where tenant_id, system_id, user_id, key_type and <static|dynamic> are filled in at runtime.
     *   key_type is sshkey, password, accesskey, token, tmskey or cert
     *   and S1 is the reserved SecretName associated with the Systems.
     *
     * Hence, the following code
     *     new SKSecretReadParms(SecretType.System).setSecretName(TOP_LEVEL_SECRET_NAME)
     *     sParms.setTenant(rUser.getOboTenantId()).setSysId(systemId).setSysUser(targetUserPath);
     *
     */
    Credential credential = null;
    try
    {
      // Construct basic SK secret parameters
      // Establish secret type ("system") and secret name ("S1")
      var sParms = new SKSecretReadParms(SecretType.System).setSecretName(TOP_LEVEL_SECRET_NAME);

      // Fill in systemId and targetUserPath for the path to the secret.
      String targetUserPath = getTargetUserSecretPath(credTargetUser, isStaticEffectiveUser);

      // Set tenant, system and user associated with the secret.
      // These values are used to build the vault path to the secret.
      sParms.setTenant(oboTenant).setSysId(systemId).setSysUser(targetUserPath);

      // NOTE: For secrets of type "system" setUser value not used in the path, but SK requires that it be set.
      sParms.setUser(oboUser);
      // Set key type based on authn method
      if (authnMethod.equals(AuthnMethod.PASSWORD))        sParms.setKeyType(KeyType.password);
      else if (authnMethod.equals(AuthnMethod.PKI_KEYS))   sParms.setKeyType(KeyType.sshkey);
      else if (authnMethod.equals(AuthnMethod.ACCESS_KEY)) sParms.setKeyType(KeyType.accesskey);
      else if (authnMethod.equals(AuthnMethod.TOKEN))      sParms.setKeyType(KeyType.token);
      else if (authnMethod.equals(AuthnMethod.TMS_KEYS))   sParms.setKeyType(KeyType.tmskey);
      else if (authnMethod.equals(AuthnMethod.CERT))       sParms.setKeyType(KeyType.cert);

      // Retrieve the secrets
      SkSecret skSecret = sysUtils.getSKClient(rUser).readSecret(sParms);
      if (skSecret == null) return null;
      Map<String, String> dataMap = skSecret.getSecretMap();
      if (dataMap == null) return null;

      // Determine the loginUser and tms attributes associated with the credential.
      // Get the full CredInfo record. Needed for creating the returned credential.
      CredentialInfo ci = dao.getCredInfo(oboTenant, systemId, credTargetUser, isStaticEffectiveUser);
      // If static there is no mapping and tms is not relevant, it is targetUser.
      // If dynamic then need to also consider TMS.
      String loginUser;
      String tmsLoginUser = (ci==null) ? null : ci.getTmsLoginUser();
      String tmsResourceProvider = (ci==null) ? null : ci.getTmsResourceProvider();
      String tmsResourceProviderAccount = (ci==null) ? null : ci.getTmsResourceProviderAccount();
      String loginUserMapping = (ci==null) ? null : ci.getLoginUserMapping();
      // Determine loginUser.
      loginUser = determineHostLoginUserAtCredFetch(isStaticEffectiveUser, authnMethod, tmsLoginUser,
                                                    loginUserMapping, credTargetUser);
      // Create a credential
      String nullCert = null;
      credential = new Credential(authnMethod, loginUser,
              dataMap.get(SK_KEY_PASSWORD),
              dataMap.get(SK_KEY_PRIVATE_KEY),
              dataMap.get(SK_KEY_PUBLIC_KEY),
              dataMap.get(SK_KEY_ACCESS_KEY),
              dataMap.get(SK_KEY_ACCESS_SECRET),
              dataMap.get(SK_KEY_ACCESS_TOKEN),
              dataMap.get(SK_KEY_REFRESH_TOKEN),
              nullCert,  //dataMap.get(CERT) NOTE: get ssh certificate when supported
              dataMap.get(SK_KEY_TMS_PRIVATE_KEY),
              dataMap.get(SK_KEY_TMS_PUBLIC_KEY),
              dataMap.get(SK_KEY_TMS_FINGERPRINT),
              tmsResourceProvider, tmsResourceProviderAccount);
    }
    catch (TapisClientException | TapisException tce)
    {
      // If tapis client exception then log error but continue so null is returned.
      log.warn(tce.toString());
      credential = null;
    }
    return credential;
  }

  /**
   * Build a TapisSystem client credential based on the TSystem model credential
   * Needed for shared code that expects to use the java wrapper client generated credential model.
   * Called by SystemsServiceImpl.createClientTapisSystemFromTSystem()
   *
   * @param cred Credential from Systems service model object
   * @param authnMethod Authentication method
   * @return TapisSystem Java wrapper client credential
   */
  static edu.utexas.tacc.tapis.systems.client.gen.model.Credential buildAuthnCred(Credential cred, AuthnMethod authnMethod)
  {
    if (cred == null) return null;
    var c = new edu.utexas.tacc.tapis.systems.client.gen.model.Credential();
    // Convert the service enum to the client enum.
    var am = EnumUtils.getEnum(AuthnEnum.class, authnMethod.name());
    c.setAuthnMethod(am);
    c.setAccessKey(cred.getAccessKey());
    c.setAccessSecret(cred.getAccessSecret());
    c.setPassword(cred.getPassword());
    c.setPublicKey(cred.getPublicKey());
    c.setPrivateKey(cred.getPrivateKey());
    c.setAccessToken(cred.getAccessToken());
    c.setRefreshToken(cred.getRefreshToken());
    c.setTmsPublicKey(cred.getTmsPublicKey());
    c.setTmsPrivateKey(cred.getTmsPrivateKey());
    c.setTmsFingerprint(cred.getTmsFingerprint());
    c.setCertificate(cred.getCertificate());
    c.setLoginUser(cred.getLoginUser());
    return c;
  }

  /*-------------------------------------------------------------------------*/
  /*                 Methods for SYSTEMS_CRED_INFO table                     */
  /*-------------------------------------------------------------------------*/

  /*
   * Check the CredInfo records and update as needed
   * NOTE: This method should only be called at startup when there is only a single thread running.
   *  - Mark IN_PROGRESS records as FAILED
   *  - Create PENDING records as needed for undeleted systems that have a static effectiveUserId
   *  - Update FAILED records to PENDING
   */
  synchronized void initCredInfo(ResourceRequestUser rUser)
  {
    // Log startup and number of records in DB
    int totalCount = dao.getCredInfoTotalCount();
    log.info(LibUtils.getMsg("SYSLIB_CREDINFO_INIT_BEGIN", totalCount));

    // Mark all IN_PROGRESS records as FAILED
    String failMsg = LibUtils.getMsg("SYSLIB_CREDINFO_INIT_MARK_FAILED_BEGIN");
    log.info(failMsg);
    int numRecords = dao.credInfoMarkAllInProgressAsFailed(rUser, failMsg);
    log.info(LibUtils.getMsg("SYSLIB_CREDINFO_INIT_MARK_FAILED_END", numRecords));

    // Create records as needed for undeleted systems that have a static effectiveUserId
    log.info(LibUtils.getMsg("SYSLIB_CREDINFO_INIT_STATIC_BEGIN"));
    numRecords = dao.credInfoCreatePendingForStaticSystems();
    log.info(LibUtils.getMsg("SYSLIB_CREDINFO_INIT_STATIC_END", numRecords));

    // Update FAILED records to PENDING
    log.info(LibUtils.getMsgAuth("SYSLIB_CREDINFO_INIT_FAILED_PENDING_BEGIN", rUser));
    numRecords = dao.credInfoMarkAllFailedAsPending(rUser);
    log.info(LibUtils.getMsgAuth("SYSLIB_CREDINFO_INIT_FAILED_PENDING_END", rUser, numRecords));

    // Process PENDING records. Sync up Systems DB with SK records.
    log.info(LibUtils.getMsg("SYSLIB_CREDINFO_INIT_SYNC_PENDING_BEGIN"));
    syncPendingCredInfoRecords(rUser);
    log.info(LibUtils.getMsg("SYSLIB_CREDINFO_INIT_SYNC_PENDING_END"));

    // Log end and current number of records in table
    totalCount = dao.getCredInfoTotalCount();
    log.info(LibUtils.getMsg("SYSLIB_CREDINFO_INIT_END", totalCount));
  }

  /*
   * Update CredentialInfo hostLoginUser. Use this rather than direct dao call so status transitions are validated.
   * If old and new values are the same then it is a NO-OP, simply return.
   * The provided credInfo object is updated and returned.
   */
  void updateCredInfoHostLoginUser(ResourceRequestUser rUser, CredentialInfo credInfo, String hostLoginUser, String opName)
  {
    // If no change it is a NO-OP
    if (credInfo.getHostLoginUser().equals(hostLoginUser)) return;
    updateCredInfoStatus(rUser, credInfo, SyncStatus.PENDING, opName);
    updateCredInfoStatus(rUser, credInfo, SyncStatus.IN_PROGRESS, opName);
    // Update hostLoginUser and hasCred related attributes.
    credInfo.setHostLoginUser(hostLoginUser);
    credInfo.setHasPassword(false);
    credInfo.setHasPkiKeys(false);
    credInfo.setHasAccessKey(false);
    credInfo.setHasToken(false);
    credInfo.setHasTmsKeys(false);
    credInfo.setHasCredentials(false);
    LocalDateTime updated = TapisUtils.getUTCTimeNow();
    credInfo.setUpdated(updated.toInstant(ZoneOffset.UTC));
    // Persist the update
    dao.updateCredInfoRecord(credInfo, updated);
    updateCredInfoStatus(rUser, credInfo, SyncStatus.COMPLETED, opName);
  }

  /*
   * Given a CredentialInfo record in the PENDING state, sync it with SK.
   * Note that this is run during startup (single-threaded) and during maintenance (multithreaded).
   *
   * If record does not exist or is not in PENDING state that is OK, simply return.
   * If record exists and still in PENDING, after this update it will be in COMPLETED or FAILED state.
   *
   * NOTE: This happens during service startup and at regular intervals when maintenance task runs.
   */
  void syncPendingCredInfo(ResourceRequestUser rUser, CredentialInfo credInfo)
  {
    String opName = "syncPendingCredInfo";
    // We are mutating a CredInfo record so synchronize around the class
    synchronized (CredUtils.class)
    {
      // If record does not exist or is not in PENDING state that is OK, simply return.
      CredentialInfo credInfoDB = dao.getCredInfo(credInfo);
      if (credInfoDB == null || !SyncStatus.PENDING.equals(credInfoDB.getSyncStatus())) return;

      // Update status to IN_PROGRESS
      credInfo = updateCredInfoStatus(rUser, credInfo, SyncStatus.IN_PROGRESS, opName);

      // Do the hard work, sync the record with SK
      try
      {
        // Sync records. Attributes updated: hasCredentials, hasPassword, hasPkiKeys, hasAccessKey, hasToken, hasTmsKeys
        // This method does not update the CredInfo table, just the credInfo in-memory object.
        credInfo = readCredInfoFromSK(rUser, credInfo);
        // NOTE: For service startup and the maintenance task, the values of hostLoginUser and loginUserMapping from the
        //       DB should be correct. Unlike for cred create, there should be no need to sync those 2 attributes.

        // Update CredInfo record in table, including reset of failed attributes and setting status to COMPLETED
        updateCredInfoToCompleted(rUser, credInfo);
      }
      catch (Exception e)
      {
        // Update failure related attributes of the credInfo
        credInfo.setSyncFailed(TapisUtils.getUTCTimeNow().toInstant(ZoneOffset.UTC));
        credInfo.incrementSyncFailCount();
        credInfo.setSyncFailMessage(e.getMessage());
        credInfo.setSyncStatus(SyncStatus.FAILED);
        // Log error, update the credInfo record to FAILED.
        String msg = LibUtils.getMsgAuth("SYSLIB_CREDINFO_SYNC_FAIL", rUser, credInfo.getTenant(), credInfo.getSystemId(),
              credInfo.getTapisUser(), credInfo.getHostLoginUser(), credInfo.isStatic(),
              credInfo.getSyncFailCount() + 1, e.getMessage(), opName);
        log.error(msg);
        // Update the credInfo record to FAILED.
        updateCredInfoToFailed(rUser, credInfo, e.getMessage());
      }
    }
  }

  /*
   * Sync of all CredInfo PENDING records with SK.
   * Note that this is run during startup (single-threaded) and during maintenance (multithreaded).
   */
  void syncPendingCredInfoRecords(ResourceRequestUser rUser)
  {
    // Find all PENDING records
    List<CredentialInfo> pendingRecords = dao.credInfoGetRecordsInStatus(SyncStatus.PENDING);
    log.info(LibUtils.getMsg("SYSLIB_MAINT_CREDINFO_PENDING_COUNT", pendingRecords.size()));
    // For each record sync it with SK
    for (CredentialInfo credInfo: pendingRecords)
    {
       syncPendingCredInfo(rUser, credInfo);
    }
  }

  /*
   * Update of all CredInfo FAILED records to PENDING
   */
  void credInfoMarkFailedAsPending(ResourceRequestUser rUser)
  {
    String opName = "credInfoMarkFailedAsPending";
    // Find all FAILED records
    List<CredentialInfo> failedRecords = dao.credInfoGetRecordsInStatus(SyncStatus.FAILED);
    String msg = LibUtils.getMsg("SYSLIB_MAINT_CREDINFO_FAIL_COUNT", failedRecords.size());
    log.info(msg);
    // For each record update the status
    for (CredentialInfo credInfo: failedRecords)
    {
      // We are mutating a CredInfo record so synchronize around the class
      synchronized (CredUtils.class)
      {
        // If record does not exist or is not in FAILED state that is OK, simply return.
        CredentialInfo credInfoDB = dao.getCredInfo(credInfo);
        if (credInfoDB == null || !SyncStatus.FAILED.equals(credInfoDB.getSyncStatus())) continue;
        // Update status to FAILED
        updateCredInfoStatus(rUser, credInfo, SyncStatus.IN_PROGRESS, opName);
      }
    }
  }

  /*
   * Update CredentialInfo hasCredentials attribute based on current defaultAuthnMethod for the system.
   * All records associated with the system will be updated unless updates are currently in progress
   *
   * NOTE: Since we are synchronizing here no updates should be IN_PROGRESS.
   *       Any FAILED or PENDING records will get updated later by the maintenance task.
   */
  void updateCredInfoHasCredentials(ResourceRequestUser rUser, TSystem sys)
  {
    String opName = "updateCredInfoHasCredentials";
    AuthnMethod authnMethod = sys.getDefaultAuthnMethod();
    // We are mutating CredInfo records so synchronize around the class
    synchronized (CredUtils.class)
    {
      // Get all CredInfo records associated with the system.
      List<CredentialInfo> ciList = dao.getCredInfoRecordsForSystem(sys.getTenant(), sys.getId());
      // For each record update hasCredentials
      for (CredentialInfo ci : ciList)
      {
        // If not in COMPLETED state move on
        if (!SyncStatus.COMPLETED.equals(ci.getSyncStatus())) continue;

        // Update status to IN_PROGRESS
        ci = updateCredInfoStatus(rUser, ci, SyncStatus.IN_PROGRESS, opName);

        // Determine if credentials are registered for defaultAuthnMethod of the system
        boolean hasCredentials = (AuthnMethod.PASSWORD.equals(authnMethod) && ci.hasPassword()) ||
              (AuthnMethod.PKI_KEYS.equals(authnMethod) && ci.hasPkiKeys()) ||
              (AuthnMethod.ACCESS_KEY.equals(authnMethod) && ci.hasAccessKey()) ||
              (AuthnMethod.TOKEN.equals(authnMethod) && ci.hasToken() ) ||
              (AuthnMethod.TMS_KEYS.equals(authnMethod) && ci.hasTmsKeys());

        // Update hasCredentials
        dao.updateCredInfoHasCredentials(ci, hasCredentials);
        log.trace(LibUtils.getMsgAuth("SYSLIB_CREDINFO_SET_HASCREDS", rUser, ci.getTenant(), ci.getSystemId(),
                                 ci.getTapisUser(), ci.getHostLoginUser(), ci.isStatic(), hasCredentials, opName));


        // Update status to COMPLETED
        updateCredInfoStatus(rUser, ci, SyncStatus.COMPLETED, opName);
      }
    }
  }

  /*
   * Update CredentialInfo record based on changes to defaultAuthnMethod or effUser.
   * Used as part of patch and put update operations.
   * In theory PUT will never change effUser, but we will leave this method general purpose in case that ever changes.
   * All records associated with the system will be updated unless updates are currently in progress
   *
   * NOTE: Since we are synchronizing here no updates should be IN_PROGRESS.
   *       Any FAILED or PENDING records will get updated later by the maintenance task.
   *
   * We might be going back and forth between static and dynamic or going from one static effUser to another,
   *   so we need to handle both scenarios.
   */
  void updateCredInfoRecordsForSystem(ResourceRequestUser rUser, TSystem sys, AuthnMethod origDefaultAuthnMethod,
                                      String origEffUser, String opName)
  {
    AuthnMethod authnMethod = sys.getDefaultAuthnMethod();
    String effUser = sys.getEffectiveUserId();

    boolean authnChanged = !authnMethod.equals(origDefaultAuthnMethod);
    boolean effUserChanged = !effUser.equals(origEffUser);

    // If no changes then simply return
    if (!authnChanged && !effUserChanged) return;

    boolean isStaticEffUser = !effUser.equals(APIUSERID_VAR);

    // Something has changed:
    //    1. Start synchronized block
    //    2. Make sure we have at least one record, for system owner.
    //    3. For each record update hasCredentials base on current authnMethod.
    // We will be updating CredInfo records so synchronize.
    synchronized (CredUtils.class)
    {
      // Fetch credInfo record for owner, if it exists. Use possibly new value of effUser
      CredentialInfo ownerCredInfo;
      {
        ownerCredInfo = dao.getCredInfo(sys.getTenant(), sys.getId(), sys.getOwner(), isStaticEffUser);
        // If it did not yet exist then create it
        if (ownerCredInfo == null)
        {
          // No record yet existed, so logUserMapping is null
          createCredInfoForOwnerAsNeeded(rUser, sys, isStaticEffUser, opName);
          ownerCredInfo = dao.getCredInfo(sys.getTenant(), sys.getId(), sys.getOwner(), isStaticEffUser);
        }

        // If static and effUser is changing we need to remove credentials for previous static effUser
        //   and update hasCredentials.
        if (isStaticEffUser && effUserChanged)
        {
          // Remove credentials for old eff user
          deleteCredential(rUser, sys, origEffUser, isStaticEffUser, SystemOperation.removeCred);
          updateCredInfoHostLoginUser(rUser, ownerCredInfo, effUser, opName);
        }
        // Update CredentialInfo hasCredentials attribute based on current defaultAuthnMethod for the system.
        // Note: There may be multiple credInfo records for the system. This call updates all of them.
        updateCredInfoHasCredentials(rUser, sys);
      }
    }
  }

  /*
   * Given a TSystem and user making the request, fetch a credInfo record.
   * Returns null if no record exists.
   */
  CredentialInfo getCredInfo(ResourceRequestUser rUser, TSystem sys, String oboOrImpersonatedUser,
                             boolean isStaticEffUsr)
  {
    // Determine tapisUser for looking up CredInfo
    // If static use effectiveUserId, else use oboOrImpersonatedUser
    String credTargetUser = (isStaticEffUsr) ? sys.getEffectiveUserId() : oboOrImpersonatedUser;
    String tapisUser = isStaticEffUsr ? rUser.getOboUserId() : credTargetUser;
    return dao.getCredInfo(sys.getTenant(), sys.getId(), tapisUser, isStaticEffUsr);
  }

  /*
   * Given a TSystem and isStatic create a CredInfo record for system owner if none exists.
   * If record exists no update is made.
   *
   * There are a few cases where we want to make sure at least one record exists:
   *   1. During system create when credentials are not provided.
   *   2. During a put or patch update when authnMethod or effUser have changed.
   *   3. During a changeOwner operation when isStatic is false.
   *   4. After deleting a CredInfo record.
   */
   void createCredInfoForOwnerAsNeeded(ResourceRequestUser rUser, TSystem sys, boolean isStaticEffUser, String opName)
   {
     CredentialInfo credInfo;
     String tapisUser = sys.getOwner();
     // We only use these for credInfo not already in DB, so they should all be null.
     String loginUserMapping = null, tmsLoginUser = null, tmsResourceProvider = null, tmsResourceProviderAccount = null;
     // Use a synchronized block for the operation.
     synchronized (CredUtils.class)
     {
       // Look for existing CredInfo record, if none then create one.
       credInfo = dao.getCredInfo(sys.getTenant(), sys.getId(), tapisUser, isStaticEffUser);
       if (credInfo == null)
       {
         // Record does not already exist, create it. Note we go through all states PENDING->IN_PROGRESS->COMPLETED
         //   because we want to make sure we never violate allowed state transitions.

         // Determine host login user. If static use effUser, else it is the tapisUser==sysOwner.
         String hostLoginUser = (isStaticEffUser) ? sys.getEffectiveUserId() : tapisUser;

         credInfo = new CredentialInfo(sys.getSeqId(), sys.getTenant(), sys.getId(), tapisUser, isStaticEffUser, hostLoginUser,
                           loginUserMapping, tmsLoginUser, tmsResourceProvider, tmsResourceProviderAccount, SyncStatus.PENDING);
         credInfo = dao.createCredInfo(rUser, credInfo);
         updateCredInfoStatus(rUser, credInfo, SyncStatus.IN_PROGRESS, opName);
         updateCredInfoStatus(rUser, credInfo, SyncStatus.COMPLETED, opName);
         // Log successful operation
         String msg = LibUtils.getMsgAuth("SYSLIB_CREDINFO_CREATED", rUser, credInfo.getTenant(), credInfo.getSystemId(),
                                          credInfo.getTapisUser(), isStaticEffUser, hostLoginUser, loginUserMapping,
                                          tmsLoginUser, tmsResourceProvider, tmsResourceProviderAccount);
         log.debug(msg);
       }
     }
   }

   /*
    * As part of changeOwner operation, create or update CredInfo record for a system with a static effUser.
    * If a CredInfo record already exists for old owner then delete it and create a new
    * one for the new owner with all values the same except for tapisUser which is set to the new owner.
    * If no CredInfo record exists for old owner then create a record for the new owner.
    */
  void updateStaticCredInfoWithNewOwner(ResourceRequestUser rUser, TSystem sys, String oldOwner, String newOwner,
                                        String opName)
  {
    String tapisUser;
    CredentialInfo credInfo;
    boolean isStaticEffUser = true;
    // For static effUser hostLogin is always effUser.
    String hostLoginUser = sys.getEffectiveUserId();

    // Use a synchronized block for the operation.
    synchronized (CredUtils.class)
    {
      // Look for CredInfo record associated with old owner
      tapisUser = oldOwner;
      credInfo = dao.getCredInfo(sys.getTenant(), sys.getId(), tapisUser, isStaticEffUser);
      if (credInfo == null)
      {
        // Record does not already exist, create it using new owner as tapisUser.
        tapisUser = newOwner;
        // First check that a record does not exist. There should never be one.
        CredentialInfo ci = dao.getCredInfo(sys.getTenant(), sys.getId(), tapisUser, isStaticEffUser);
        if (ci != null)
        {
          String msg = LibUtils.getMsgAuth("SYSLIB_CREDINFO_ERR1", rUser, ci.getTenant(), ci.getSystemId(),
                                           isStaticEffUser, oldOwner, newOwner);
          log.error(msg);
          throw new WebApplicationException(msg);
        }
        credInfo = new CredentialInfo(sys.getSeqId(), sys.getTenant(), sys.getId(), tapisUser, isStaticEffUser,
                         hostLoginUser, nullLoginUserMapping, nullTmsLoginUser, nullTmsResourceProvider,
                         nullTmsResourceProviderAccount, SyncStatus.PENDING);
      }
      else
      {
        // Record exists. Delete old record and create new one replacing tapisUser with newOwner.
        dao.deleteCredInfoRecord(credInfo);
        tapisUser = newOwner;
        int syncFailCount = 0;
        String syncFailMsg = null;
        Instant syncFailTimestamp = null;
        Instant utcNow = TapisUtils.getUTCTimeNow().toInstant(ZoneOffset.UTC);
        credInfo = new CredentialInfo(sys.getSeqId(), sys.getTenant(), sys.getId(), tapisUser, isStaticEffUser,
                hostLoginUser, nullLoginUserMapping, nullTmsLoginUser, nullTmsResourceProvider,
                nullTmsResourceProviderAccount, credInfo.hasCredentials(), credInfo.hasPassword(), credInfo.hasPkiKeys(),
                credInfo.hasAccessKey(), credInfo.hasToken(), credInfo.hasTmsKeys(),
                SyncStatus.PENDING, syncFailCount, syncFailMsg, syncFailTimestamp, utcNow, utcNow);
      }
      // Now create the record in the DB
      // Note we go through all states PENDING->IN_PROGRESS->COMPLETED because we want to make sure we never
      // violate allowed state transitions.
      credInfo = dao.createCredInfo(rUser, credInfo);
      updateCredInfoStatus(rUser, credInfo, SyncStatus.IN_PROGRESS, opName);
      updateCredInfoStatus(rUser, credInfo, SyncStatus.COMPLETED, opName);
      // Log successful operation
      String msg = LibUtils.getMsgAuth("SYSLIB_CREDINFO_CREATED", rUser, credInfo.getTenant(), credInfo.getSystemId(),
              credInfo.getTapisUser(), isStaticEffUser, hostLoginUser, nullLoginUserMapping,
              nullTmsLoginUser, nullTmsResourceProvider, nullTmsResourceProviderAccount);
      log.debug(msg);
    }
  }

  /* **************************************************************************** */
  /*                                Private Methods                               */
  /* **************************************************************************** */

  /*
   * For credential fetch operation, determine the host login user, i.e. the resolved effectiveUserId.
   */
  private static String determineHostLoginUserAtCredFetch(boolean isStaticEffectiveUser, AuthnMethod authnMethod,
                                                 String tmsLoginUser, String loginUserMapping, String credTargetUser)
  {
    if (isStaticEffectiveUser)
    {
      // If static always the target user
      return credTargetUser;
    }
    else
    {
      // This is the dynamic case, so targetUser must be a Tapis user.
      // If TMS we use tmsLoginUser, else if so then the mapped value becomes loginUser, else loginUser=targetUser
      if (authnMethod.equals(AuthnMethod.TMS_KEYS))
      {
        return tmsLoginUser;
      }
      else
      {
        if (!StringUtils.isBlank(loginUserMapping))
        {
          // The target user has a mapped login user, so use it.
          return loginUserMapping;
        }
        else
        {
          // No mapping, final fallback is the target user
          return credTargetUser;
        }
      }
    }
  }

  /*
   * For credential creation operation, determine the host login user, i.e. the resolved effectiveUserId.
   * Based on isStatic, tmsLoginUser and loginUserMapping from the credential being provided.
   */
  private String determineHostLoginUserAtCredCreate(String sysTenant, String sysId, String credTargetUser,
                                                    String credLoginUserMapping, String tmsLoginUser,
                                                    boolean createTmsKeys, boolean isStatic)
  {
    String hostLoginUser = null;
    // Determine hostLoginUser.
    // If static then return credTargetUser
    // else if TMS then return tmsLoginUser
    // else if dynamic and there is a login user mapping then return login user mapping
    // else if dynamic and no login user mapping return credTargetUser
    if (isStatic)
    {
      hostLoginUser = credTargetUser;
    }
    else if (createTmsKeys) {
      // Since this is a cred create operation, the tmsLoginUser must be provided in the createCred request.
      // It might also be in the CredInfo record in the DB, but we ignore the one in the DB since possibly it is
      //   being updated. If the provided tmsLoginUser is null or empty the error will be caught elsewhere.
      hostLoginUser = tmsLoginUser;
    }
    else
    {
      // Since this is a cred create operation, the host login user mapping might be in the DB or part of the incoming
      //   credential or in both or in neither. The one in the credential has priority because it will be replacing the DB record
      if (StringUtils.isBlank(credLoginUserMapping)) credLoginUserMapping = dao.getLoginUserMapping(sysTenant, sysId, credTargetUser, isStatic);
      if (!StringUtils.isBlank(credLoginUserMapping)) hostLoginUser = credLoginUserMapping;
      // If there was no mapping in Cred or in DB then it is the target user
      if (StringUtils.isBlank(hostLoginUser))
      {
        hostLoginUser = credTargetUser;
      }
    }
    return hostLoginUser;
  }

  /* NOTE: This is called before the call to TMS credential server, so we do not set the tms attributes.
   *       But after this call we know that the tenant is correctly configured, and we have tmsRP and tmsRPAcct.
   * Make sure we are configured for TMS keys and that the system allows for it
   * Check:
   *  1. We have a tenant record
   *  2. The Tapis site is configured for TMS
   *  3. System type must allow for TMS
   *  4. There is no login user mapping and effectiveUserId must be dynamic
   *  5. TMS is supported for tenant by being in the legacy allowed list. If yes, return.
   *  6. TMS is supported for tenant based on information from the tenant record. Check that:
   *     a. Mode is not UNSUPPORTED
   *     b. RPAccount is provided
   *     c. If mode is EXPLICIT then tmsRP must be provided.
   *     d. If mode is IMPLICIT then tmsRP must not be provided and tmsRP must be available from the tenant record
   * NOTE: For backward compatibility, we still support having a list of allowed tenants and a single legacy TMS
   *       client id and secret configured for Tapis. This will allow for supporting the many portals at TACC
   *       that use TMS keys. At some point we should set up a TMS client id and secret for each tenant.
   */
   private static void validateTmsConfig(ResourceRequestUser rUser, TSystem sys, Credential cred,
                                         ReqCreateCredential reqCreateCred, boolean isStaticEffUsr)
           throws TapisException
   {
     String msg;
     String sysId = sys.getId();
     String tmsRP = (reqCreateCred == null) ? null : reqCreateCred.getTmsResourceProvider();
     String tmsRPAccount = (reqCreateCred == null) ? null : reqCreateCred.getTmsResourceProviderAccount();

     // 1. Must have a tenant for getting TMS client id, mode, etc. If mode is ImplicitTrust need resourceProvider name.
     // We should always be able to get the tenant record. If this is null there is a serious problem.
     Tenant tenant = TenantManager.getInstance().getTenant(sys.getTenant());
     if (tenant == null)
     {
       msg = LibUtils.getMsgAuth("SYSLIB_TENANT_RECORD_ERROR", rUser, sysId, "validateTmsConfig");
       log.error(msg);
       throw new WebApplicationException(msg);
     }
     String tenantId = tenant.getTenantId();
     if (StringUtils.isBlank(tenantId))
     {
       msg = LibUtils.getMsgAuth("SYSLIB_CRED_TMS_KEYS_TENANT_NOT_FOUND", rUser, tenantId, sysId);
       throw new BadRequestException(msg);
     }

     // 2. Make sure we are configured for TMS support
     if (!CredUtils.tmsEnabled)
     {
       msg = LibUtils.getMsgAuth("SYSLIB_CRED_TMS_KEYS_NOT_CFG", rUser, sysId);
       throw new BadRequestException(msg);
     }

     // 3. System type must allow for TMS
     if (!SystemType.LINUX.equals(sys.getSystemType()))
     {
       msg = LibUtils.getMsgAuth("SYSLIB_CRED_TMS_KEYS_INVALID_SYS_TYPE", rUser, sysId, sys.getSystemType());
       throw new BadRequestException(msg);
     }

     // 4. TMS not supported with mapped loginUser or static eff user
     if (!StringUtils.isBlank(cred.getLoginUser()) || isStaticEffUsr)
     {
       msg = LibUtils.getMsgAuth("SYSLIB_CRED_TMS_KEYS_NOT_ALLOWED", rUser, sysId, cred.getLoginUser(), isStaticEffUsr);
       throw new BadRequestException(msg);
     }

     // 5. TMS is supported for tenant.
     // If tenant not in the allowed list then validate using the tenant record.
     // If in the legacy allowed list then we will later need to set the tmsMode to Implicit and use the globally
     //   configured Tapis tms client.
     // This is the last check, so if in the legacy allowed list we can simply return.
     if (RuntimeParameters.getInstance().getTmsAllowedTenants().contains(tenantId)) return;

     // Check that TMS is supported for tenant based on information from the tenant record.
     // Tenant is not in legacy allow list, check details of tenant record.


     // 6a. Mode is not UNSUPPORTED
     // TODO Determine tmsMode
     // TODO Hard code to explicit for now, so we can test that case. Note we can test the implicit case by using the legacy option
     //             where the tenant is the list of allowed tenants and we use the legacy Tapis site client id and secret.
     // TODO String tmsModeStr = sysTenant.getTmsMode();
     String tmsModeStr = TmsModeType.EXPLICIT_TRUST.name(); // TODO - get from tenant record
     TmsModeType tmsMode;
     try { tmsMode = TmsModeType.valueOf(tmsModeStr); }
     catch (IllegalArgumentException e)
     {
       msg = LibUtils.getMsgAuth("SYSLIB_CRED_TMS_KEYS_MODE_UNKNOWN", rUser, tenant.getTenantId(), sysId, tmsModeStr);
       log.error(msg, e);
       throw new BadRequestException(msg, e);
     }
     // Check if TMS is supported for the tenant. Not all tenants are allowed to create TMS credentials
     if (SystemsServiceImpl.TmsModeType.UNSUPPORTED.equals(tmsMode))
     {
       msg = LibUtils.getMsgAuth("SYSLIB_CRED_TMS_KEYS_TENANT_NOT_SUPPORTED", rUser, tenant.getTenantId(), sysId, tmsMode.name());
       throw new BadRequestException(msg);
     }

     // 6b. For explicit and implicit modes RPAccount must be provided
     if (StringUtils.isBlank(tmsRPAccount))
     {
       msg = LibUtils.getMsgAuth("SYSLIB_CRED_TMS_KEYS_RP_ACCT_MISSING", rUser, tenant.getTenantId(), sysId, tmsMode.name());
       throw new BadRequestException(msg);
     }

     // 6c. If mode is EXPLICIT then tmsRP must be provided.
     if (TmsModeType.EXPLICIT_TRUST.equals(tmsMode) && StringUtils.isBlank(tmsRP))
     {
       msg = LibUtils.getMsgAuth("SYSLIB_CRED_TMS_KEYS_RP_MISSING", rUser, tenant.getTenantId(), sysId, tmsMode.name());
       throw new BadRequestException(msg);
     }

     // 6d. If mode is IMPLICIT then tmsRP must not be provided and tmsRP must be available from the tenant record
     if (TmsModeType.IMPLICIT_TRUST.equals(tmsMode))
     {
       if (StringUtils.isNotBlank(tmsRP))
       {
         msg = LibUtils.getMsgAuth("SYSLIB_CRED_TMS_KEYS_RP_PROVIDED", rUser, tenant.getTenantId(), sysId, tmsMode.name(), tmsRP);
         throw new BadRequestException(msg);
       }
       // TODO hard code to tacc for now
       String tmsRP1 = TMS_LEGACY_RESOURCE_PROVIDER;   // TODO       if (StringUtils.isBlank(tenant.getTmsResourceProvider()))
       if (StringUtils.isBlank(tmsRP1))
       {
         msg = LibUtils.getMsgAuth("SYSLIB_CRED_TMS_KEYS_RP_NOT_IN_TENANT", rUser, tenantId, sysId, tmsMode.name());
         throw new BadRequestException(msg);
       }
     }
   }

  /**
   * Call the TMS server to generate a TMS keypair and fingerprint.
   * Example: curl -k -X POST -H "content-type: application/json" \
   *           -H "X-TMS-TENANT: $TMS_TENANT"
   *           -H "X-TMS-CLIENT-ID: $TMS_CLIENT_ID" \
   *           -H "X-TMS-CLIENT-SECRET: $TMS_CLIENT_KEY" \
   *           $TMS_URL/v1/tms/pubkeys/creds -d @$1
   * Example req body
   * { "tms_identity": "testuser1", "host": "testhost1", "host_account": "testhostaccount1",
   *   "num_uses": -1, "ttl_minutes": -1}
   *
   * @param rUser ResourceRequest user
   * @param system Tapis system
   * @param credTargetUser Host account user
   * @return tms key info
   * @throws TapisException on error
   */
  private static TmsKeys createTmsKeys(ResourceRequestUser rUser, TSystem system, String credTargetUser,
                                       ReqCreateCredential reqCreateCred)
          throws TapisException
  {
    String tmsRP = (reqCreateCred == null) ? null : reqCreateCred.getTmsResourceProvider();
    String tmsRPAccount = (reqCreateCred == null) ? null : reqCreateCred.getTmsResourceProviderAccount();
    // Call TMS to generate the keypair and fingerprint
    // Example server URL:
    //      tmsServerReqUrl = "https://tms-credential-server-dev.savanna.tacc.cloud/v1/tms/pubkeys/creds";
    // Example 1: TEST Example - Implicit Mode
    //    tmsClientId = "testclient1";
    //    tmsClientSecret = "secret1";
    //    tmsIdentity = "testtmsuser001@ImplicitModeTestIdP";
    //    tmsRP = "test_fake_rp"
    //    tmsRPAccount = "testrpaccount001"
    // Example 2: Explicit Mode
    //    tmsClientId = "3b684a8a-c974-4001-ab57-3f9e5190caf1"
    //    tmsClientSecret = "****"
    //    tmsIdentity = "48aa2ce8-19ab-4fd9-a663-a1f4e01aa4cc@globus" - Login to UT Austin via Globus
    //    tmsRP = "tacc"
    //    tmsRPAccount = "scblack@tacc"
    String tmsClientUser = rUser.getOboUserId();
    String tmsHost = system.getHost();
    String tmsHostAccount = credTargetUser; // TODO/TBD
    int numUses = -1;
    int ttlMinutes = -1;

    Tenant tenant = TenantManager.getInstance().getTenant(system.getTenant());
    String tenantId = tenant.getTenantId();
    // Check for legacy use of TMS by checking if the tenant is in the legacy allow list
    boolean useLegacy = RuntimeParameters.getInstance().getTmsAllowedTenants().contains(tenantId);
    String tmsClientId, tmsClientSecret;
    if (useLegacy)
    {
      tmsClientId = CredUtils.tmsLegacyClientId;
      tmsClientSecret = CredUtils.tmsLegacyClientSecret;
      tmsRP = TMS_LEGACY_RESOURCE_PROVIDER;
      // TODO/TBD: tmsRPAccount is credTargetUser? The Tapis user, e.g. scblack
      //      Confirm for legacy tmsRPAccount = tmsHostAccount = credTargetUser = Tapis User
      tmsRPAccount = credTargetUser;
    }
    else
    {
      // TODO: Hard coded client for now
      //    Test client in dev:
      //       tms_mode=ExplicitTrust
      //       name=tapis-tms-test-tenant
      //       client_id=3b684a8a-c974-4001-ab57-3f9e5190caf1
      //       client_secret=
      tmsClientId = "3b684a8a-c974-4001-ab57-3f9e5190caf1"; // TODO tmsClient = tenant.getTmsClient();
      tmsClientSecret = "bb277c4d-cfea-4459-87c4-94b851c050d8"; // TODO tmsClientSecret = tenant.getTmsClientSecret();
      // TODO Do we need to do anything for tmsRP or tmsRPAccount here?
    }

    // TODO Build the request
    var tmsRequest = new TmsRequest(tmsClientUser, tmsRP, tmsRPAccount, tmsHost, tmsHostAccount, TMS_KEY_TYPE_ED25519, numUses, ttlMinutes);
    String reqJsonStr = TapisGsonUtils.getGson(true).toJson(tmsRequest);
    RequestBody body = RequestBody.create(reqJsonStr, MediaType.parse("application/json"));
    Request.Builder requestBuilder = new Request.Builder().url(tmsServerReqUrl).post(body);

    // TODO Add headers for client id and client secret
    //    should now come from tenant record.
    Request request = requestBuilder.addHeader("X-TMS-CLIENT-ID", tmsClientId)
            .addHeader("X-TMS-CLIENT-SECRET", tmsClientSecret)
            .build();
    Call call = httpClient.newCall(request);
    String msg = null;
    String respBodyStr = null;
    int httpRespCode = -1;
    try
    {
      // Send the request to the REST endpoint
      // Use try-with-resources to auto-close the response.
      log.debug(LibUtils.getMsgAuth("SYSLIB_CRED_TMS_KEYS_REQ", rUser, system.getId(), credTargetUser, tmsServerUrl));
      try (okhttp3.Response response = call.execute())
      {
        // Get the response body as a string
        if (response.body() != null) respBodyStr = response.body().string();
        // If response status code is not in the 200s it is an error
        httpRespCode = response.code();
        if (httpRespCode < 200 || httpRespCode >= 300)
        {
          msg = LibUtils.getMsgAuth("SYSLIB_CRED_TMS_KEYS_HTTP_ERR", rUser, system.getId(), credTargetUser,
                                    tmsServerUrl, httpRespCode, respBodyStr);
          log.error(msg);
        }
      }
    }
    catch (IOException e)
    {
      msg = LibUtils.getMsgAuth("SYSLIB_CRED_TMS_KEYS_ERR", rUser, system.getId(), credTargetUser, tmsServerUrl, e.getMessage());
      log.error(msg);
    }

    // On error throw TapisException
    if (!StringUtils.isBlank(msg)) { throw new TapisException(msg); }

    // If response body was empty or null it is an error
    if (StringUtils.isBlank(respBodyStr))
    {
      msg = LibUtils.getMsgAuth("SYSLIB_CRED_TMS_KEYS_NO_BODY", rUser, system.getId(), credTargetUser, tmsServerUrl, httpRespCode);
      log.error(msg);
      throw new TapisException(msg);
    }

    // We should have a json response body with the keypair and fingerprint. Extract them.
    JsonObject respBodyJson = TapisGsonUtils.getGson().fromJson(respBodyStr, JsonObject.class);
    var privateKeyObj = respBodyJson.get("private_key");
    var publicKeyObj = respBodyJson.get("public_key");
    var publicKeyFingerprintObj = respBodyJson.get("public_key_fingerprint");
    var tmsLoginUserObj = respBodyJson.get("tms_login_user");
    // If any are null it is an error
    if (privateKeyObj == null || publicKeyObj == null || publicKeyFingerprintObj == null || tmsLoginUserObj == null)
    {
      // NOTE: These are secrets. DO NOT log values.
      msg = LibUtils.getMsgAuth("SYSLIB_CRED_TMS_KEYS_NULL_FIELD", rUser, system.getId(), credTargetUser, tmsServerUrl, httpRespCode,
                                 privateKeyObj == null ? "null" : "non-null",
                                 publicKeyObj == null ? "null" : "non-null",
                                 publicKeyFingerprintObj == null ? "null" : "non-null",
                                 tmsLoginUserObj == null ? "null" : "non-null");
      log.error(msg);
      throw new TapisException(msg);
    }
    // If any are empty it is an error
    if (StringUtils.isBlank(privateKeyObj.getAsString()) || StringUtils.isBlank(publicKeyObj.getAsString()) ||
        StringUtils.isBlank(publicKeyFingerprintObj.getAsString()) || StringUtils.isBlank(tmsLoginUserObj.getAsString()))
    {
      msg = LibUtils.getMsgAuth("SYSLIB_CRED_TMS_KEYS_NULL_FIELD", rUser, system.getId(), credTargetUser, tmsServerUrl, httpRespCode,
                                 StringUtils.isBlank(privateKeyObj.getAsString()) ? "empty" : "non-empty",
                                 StringUtils.isBlank(publicKeyObj.getAsString()) ? "empty" : "non-empty",
                                 StringUtils.isBlank(publicKeyFingerprintObj.getAsString()) ? "empty" : "non-empty",
                                 StringUtils.isBlank(tmsLoginUserObj.getAsString()) ? "empty" : "non-empty");
      log.error(msg);
      throw new TapisException(msg);
    }
    String tmsPrivateKey = privateKeyObj.getAsString();
    String tmsPublicKey = publicKeyObj.getAsString();
    String tmsPublicKeyFingerprint = publicKeyFingerprintObj.getAsString();
    String tmsLoginUser = tmsLoginUserObj.getAsString();
    String privateKeyMasked = StringUtils.isBlank(tmsPrivateKey) ? null : SECRETS_MASK;
    // If any are empty it is an error
    if (StringUtils.isBlank(tmsPrivateKey) || StringUtils.isBlank(tmsPublicKey) || StringUtils.isBlank(tmsPublicKeyFingerprint))
    {
      msg = LibUtils.getMsgAuth("SYSLIB_CRED_TMS_KEYS_EMPTY_FIELD", rUser, system.getId(), credTargetUser, tmsServerUrl,
                                httpRespCode, privateKeyMasked, tmsPublicKey, tmsPublicKeyFingerprint);
      log.error(msg);
      throw new TapisException(msg);
    }

    // Log extracted data
    msg = LibUtils.getMsgAuth("SYSLIB_CRED_TMS_KEYS_DATA", rUser, system.getId(), credTargetUser, tmsServerReqUrl,
                              httpRespCode, privateKeyMasked, tmsPublicKey, tmsPublicKeyFingerprint);
    log.debug(msg);
    return new TmsKeys(tmsPrivateKey, tmsPublicKey, tmsPublicKeyFingerprint, tmsLoginUser);
  }

  /*
   * Verify connection based on authentication method
   * NOTE that credential returned even if invalid. Caller must check Credential.getValidationResult()
   */
  private Credential verifyConnection(ResourceRequestUser rUser, String opName, TSystem tSystem1,
                                      AuthnMethod authnMethod, Credential cred, String hostLoginUser)
  {
    log.info(LibUtils.getMsgAuth("SYSLIB_CRED_VERIFY_BEGIN", rUser, tSystem1.getId(), tSystem1.getSystemType(),
             hostLoginUser, authnMethod));
    Credential retCred;
    String systemId = tSystem1.getId();
    String host = tSystem1.getHost();
    int port = tSystem1.getPort();
    SystemType systemType = tSystem1.getSystemType();
    String bucket = tSystem1.getBucketName();
    // For convenience and clarity, set a few booleans
    boolean doingLinux = AuthnMethod.PKI_KEYS.equals(authnMethod) ||
                         AuthnMethod.PASSWORD.equals(authnMethod) ||
                         AuthnMethod.TMS_KEYS.equals(authnMethod);
    boolean doingPki = AuthnMethod.PKI_KEYS.equals(authnMethod);
    boolean doingPassword = AuthnMethod.PASSWORD.equals(authnMethod);
    boolean doingAccessKey = AuthnMethod.ACCESS_KEY.equals(authnMethod);
    boolean doingTms = AuthnMethod.TMS_KEYS.equals(authnMethod);
    String msg = "No Errors";
    String validationResult;
    if ((doingLinux && !SystemType.LINUX.equals(systemType)) || (doingAccessKey && !SystemType.S3.equals(systemType)))
    {
      // System type not supported.
      msg = LibUtils.getMsgAuth("SYSLIB_CRED_NOT_SUPPORTED", rUser, systemId, systemType, hostLoginUser, authnMethod);
      retCred = new Credential(authnMethod, cred.getLoginUser(), cred.getPassword(), cred.getPrivateKey(), cred.getPublicKey(),
              cred.getAccessKey(), cred.getAccessSecret(), cred.getAccessToken(), cred.getRefreshToken(), cred.getCertificate(),
              cred.getTmsPrivateKey(), cred.getTmsPublicKey(), cred.getTmsFingerprint(), cred.getTmsResourceProvider(),
              cred.getTmsResourceProviderAccount(), Boolean.FALSE, msg);
      validationResult = "FAILED";
    }
    else if ((doingPki && (StringUtils.isBlank(cred.getPublicKey()) || StringUtils.isBlank(cred.getPrivateKey()))) ||
            (doingPassword && StringUtils.isBlank(cred.getPassword())) ||
            (doingAccessKey && (StringUtils.isBlank(cred.getAccessKey()) || StringUtils.isBlank(cred.getAccessSecret()))) ||
            (doingTms && (StringUtils.isBlank(cred.getTmsPrivateKey()) || StringUtils.isBlank(cred.getTmsPublicKey()))))
    {
      // We do not have the credentials we need
      msg = LibUtils.getMsgAuth("SYSLIB_CRED_NOT_FOUND", rUser, opName, systemId, systemType, hostLoginUser, authnMethod);
      retCred = new Credential(authnMethod, cred.getLoginUser(), cred.getPassword(), cred.getPrivateKey(), cred.getPublicKey(),
              cred.getAccessKey(), cred.getAccessSecret(), cred.getAccessToken(), cred.getRefreshToken(), cred.getCertificate(),
              cred.getTmsPrivateKey(), cred.getTmsPublicKey(), cred.getTmsFingerprint(), cred.getTmsResourceProvider(),
              cred.getTmsResourceProviderAccount(), Boolean.FALSE, msg);
      validationResult = "FAILED";
    }
    else
    {
      // Make the connection attempt
      // Try to handle as many exceptions as we can. For this reason, in each case there is a final catch of Exception
      //   which is re-thrown as a TapisException.
      log.info(LibUtils.getMsgAuth("SYSLIB_CRED_VERIFY_CONN", rUser, tSystem1.getId(), tSystem1.getSystemType(), host,
               hostLoginUser, port, authnMethod));
      TapisException te = null;
      switch(authnMethod)
      {
        case PASSWORD:
          try (SSHConnection c = new SSHConnection(host, port, hostLoginUser, cred.getPassword())) { te = null; }
          catch (TapisException e) { te = e; }
          catch (Exception e) { te = new TapisException(e.getMessage(), e); }
          break;
        case PKI_KEYS:
          try (SSHConnection c = new SSHConnection(host, port, hostLoginUser, cred.getPublicKey(), cred.getPrivateKey())) { te = null; }
          catch (TapisException e) { te = e; }
          catch (Exception e) { te = new TapisException(e.getMessage(), e); }
          break;
        case ACCESS_KEY:
          try (S3Connection c = new S3Connection(host, port, bucket, hostLoginUser, cred.getAccessKey(), cred.getAccessSecret()))
          {
            // For S3 we need to actually try to use the connection to know that the credentials are valid.
            String testKey = PathUtils.getAbsoluteKey(tSystem1.getRootDir(), "thisKeyIsUnlikelyToExistButIfItDoesThatIsOkay");
            S3Client client = c.getClient();
            try
            {
              HeadObjectRequest req = HeadObjectRequest.builder().bucket(bucket).key(testKey).build();
              client.headObject(req);
            }
            catch (NoSuchKeyException ex) { /* This indicates credentials are valid */ }
            // An S3 exception containing a status of 403 indicates invalid credentials. Check for S3Exception type is below
            catch (Exception e) { throw new TapisException(e.getMessage(), e); }
          }
          catch (TapisException e)
          {
            te = e;
          }
          break;
        case TMS_KEYS:
          try (SSHConnection c = new SSHConnection(host, port, hostLoginUser, cred.getTmsPublicKey(), cred.getTmsPrivateKey())) { te = null; }
          catch (TapisException e) { te = e; }
          catch (Exception e) { te = new TapisException(e.getMessage(), e); }
          break;
        default:
          // We should never get here, but just in case fail the verification
          msg = LibUtils.getMsgAuth("SYSLIB_CRED_NOT_SUPPORTED", rUser, systemId, systemType, hostLoginUser, authnMethod);
          log.error(msg);
          return new Credential(authnMethod, cred.getLoginUser(), cred.getPassword(), cred.getPrivateKey(),
                cred.getPublicKey(), cred.getAccessKey(), cred.getAccessSecret(), cred.getAccessToken(), cred.getRefreshToken(),
                cred.getCertificate(), cred.getTmsPrivateKey(), cred.getTmsPublicKey(), cred.getTmsFingerprint(),
                cred.getTmsResourceProvider(), cred.getTmsResourceProviderAccount(), Boolean.FALSE, msg);
      }

      // We have made the connection attempt. Check the result.
      if (te == null)
      {
        validationResult = "SUCCESS";
        // No problem with connection. Set result to TRUE
        retCred = new Credential(authnMethod, cred.getLoginUser(), cred.getPassword(), cred.getPrivateKey(),
                cred.getPublicKey(), cred.getAccessKey(), cred.getAccessSecret(), cred.getAccessToken(), cred.getRefreshToken(),
                cred.getCertificate(), cred.getTmsPrivateKey(), cred.getTmsPublicKey(), cred.getTmsFingerprint(),
                cred.getTmsResourceProvider(), cred.getTmsResourceProviderAccount(), Boolean.TRUE, null);
      }
      else
      {
        //
        // There was a problem. Try to figure out why. Set result to FALSE
        //
        validationResult = "FAILED";
        Throwable cause = te.getCause();
        String eMsg = te.getMessage();
        if (te instanceof TapisSSHAuthException && cause != null && cause.getMessage().contains(NO_MORE_AUTH_METHODS))
        {
          // There was a special message in an SSH connection exception indicating credentials invalid.
          msg = LibUtils.getMsgAuth("SYSLIB_CRED_VALID_FAIL", rUser, tSystem1.getId(), tSystem1.getSystemType(), host,
                  hostLoginUser, authnMethod, cause.getMessage());
        }
        else if (cause instanceof S3Exception && Response.Status.FORBIDDEN.getStatusCode() == ((S3Exception) cause).statusCode())
        {
          // S3 connections return status of 403 when credentials invalid.
          msg = LibUtils.getMsgAuth("SYSLIB_CRED_VALID_FAIL", rUser, tSystem1.getId(), tSystem1.getSystemType(), host,
                  hostLoginUser, authnMethod, cause.getMessage());
        }
        else
        {
          // There was a general connection failure that we do not specifically detect.
          // Are there any other special messages for S3 or SSH?
          msg = LibUtils.getMsgAuth("SYSLIB_CRED_CONN_FAIL", rUser, tSystem1.getId(), tSystem1.getSystemType(), host,
                  hostLoginUser, authnMethod, eMsg);
        }
        retCred = new Credential(authnMethod, cred.getLoginUser(), cred.getPassword(), cred.getPrivateKey(),
                cred.getPublicKey(), cred.getAccessKey(), cred.getAccessSecret(), cred.getAccessToken(), cred.getRefreshToken(),
                cred.getCertificate(), cred.getTmsPrivateKey(), cred.getTmsPublicKey(), cred.getTmsFingerprint(),
                cred.getTmsResourceProvider(), cred.getTmsResourceProviderAccount(), Boolean.FALSE, msg);
      }
    }
    log.info(LibUtils.getMsgAuth("SYSLIB_CRED_VERIFY_END", rUser, tSystem1.getId(), tSystem1.getSystemType(),
             hostLoginUser, authnMethod, validationResult, msg));
    return retCred;
  }

//  /*
//   * NOTE: No longer used (but double check)
//   * NOTE: Original plan used this during service startup. Instead, now it is handled by the standalone utility
//   * CredInfoInitJob.java
//   * Originally called from initCredInfo() using:
//   *    // Read list of records from a file and create in PENDING state.
//   *    log.info(LibUtils.getMsg("SYSLIB_CREDINFO_INIT_FROM_FILE_BEGIN"));
//   *    int numRecords = credInfoInitFromFile(rUser);
//   *    log.info(LibUtils.getMsg("SYSLIB_CREDINFO_INIT_FROM_FILE_END", numRecords));
//   * Read list of records from a file and create/update CredInfo records in PENDING state.
//   * Log errors but otherwise ignore them.
//   * Look for records in file /tmp/tapis_sys_cred_info_init.csv
//   * Records must have this format:
//   *     tenant,sysId,credTargetUser,isStatic,authnMethod
//   * Note that authnMethod is not used.
//   * Note that the cvs file can (and usually will be) generated by running the SKUtility program.
//   * Code is in tapis-security repo. For code and instructions please see SKUtility.java and SkUtilityParameters.java.
//   *
//   * From the record in the file we have the primary key values for table: tenant, sysId, isStatic
//   * Most of the other values (has_credentials, has_pki_keys, etc.) will be filled in from SK during a sync.
//   *
//   * But we still need to figure out values for tapisUser, hostLoginUser, loginUserMapping
//   *
//   * Two scenarios:
//   *
//   * 1. This method is mainly intended for initializing the CredInfo table during the initial upgrade of Tapis
//   *    from a previous version that did not support CredInfo tracking. In this case of a first run any existing
//   *    CredInfo records will have been migrated from the old loginUserMapping table. They will all have a
//   *    loginUserMapping and isStatic=false.
//   *   For each record in the CVS file a CredInfo record may or may not be in the DB:
//   *    a. CredInfo in the DB: From previous loginUserMapping record. In this case
//   *         loginUserMapping : from DB, should never be null
//   *         hostLoginUser    : if isStatic=true use effectiveUserId from system
//   *                            if isStatic=false use loginUserMapping from the DB
//   *    b. CredInfo not in DB. In this case
//   *         loginUserMapping : never set by tapisUser, use null
//   *         hostLoginUser    : if isStatic=true use effectiveUserId from system
//   *                            if isStatic=false use credTargetUser from the record
//   *
//   * 2. In addition to support for the initial upgrade, this method can also be used to force records into the
//   *    pending state or add records that somehow have been missed.
//   *    a. CredInfo in the DB: In this case
//   *         loginUserMapping : from DB, might be null
//   *         hostLoginUser    : if isStatic=true use effectiveUserId from system
//   *                            if isStatic=false and loginUserMapping!=null, use loginUserMapping from the DB
//   *                            if isStatic=false and loginUserMapping=null, use credTargetUser from the record
//   *    b. CredInfo not in DB. In this case
//   *         loginUserMapping : not available, use null
//   *         hostLoginUser    : if isStatic=true use effectiveUserId from system
//   *                            if isStatic=false use credTargetUser from the record
//   *
//   * Note that the second algorithm can be used for both scenarios, which is good, since there is no way to
//   * detect the scenario, and we want to support both scenarios.
//   */
//  private int credInfoInitFromFile(ResourceRequestUser rUser)
//  {
//    int retCount = 0;
//    Path filePath = Path.of(CREDINFO_INIT_TMP_CSV_FILE);
//    // If no file then we are done
//    if (!Files.isRegularFile(filePath))
//    {
//      log.info(LibUtils.getMsg("SYSLIB_CREDINFO_INIT_FROM_FILE_NOFILE", filePath.toString()));
//      return retCount;
//    }
//    // Read CSV records from file. If incorrect format log message and continue.
//    try (BufferedReader reader = Files.newBufferedReader(filePath))
//    {
//      CSVReader csvReader = new CSVReader(reader);
//      CredentialInfo credInfo;
//      // Read and process lines until done
//      do
//      {
//        credInfo = csvReadLineAndCreateCredInfoRecord(rUser, csvReader);
//      }
//      while (credInfo != null);
//    }
//    catch (Exception e)
//    {
//      log.error(LibUtils.getMsg("SYSLIB_CREDINFO_INIT_FROM_FILE_ERR", e.getMessage()));
//    }
//    return retCount;
//  }
//
//  /*
//   * NOTE: No longer used (but double check)
//   *       Only called from credInfoInitFromFile()
//   * Use openCSV library to read a line and parse the fields.
//   * One record per line, a CredentialInfo object is created from the data.
//   * If a CredentialInfo object already exists in the DB then status is updated to PENDING,
//   * else a new CredentialInfo record is persisted to the DB.
//   * Records must have this format:
//   *     tenant,sysId,targetUser,isStatic,authnMethod
//   * Strings are trimmed before being processed
//   * If there is an error processing a line a non-null CredInfo is still returned so processing will continue.
//   */
//  private CredentialInfo csvReadLineAndCreateCredInfoRecord(ResourceRequestUser rUser, CSVReader reader)
//  {
//    String opName = "csvReadLineAndCreateRecord";
//    String [] nextRecord;
//    CredentialInfo credInfo;
//    try
//    {
//      // Get and parse next line
//      nextRecord = reader.readNext();
//      // If last record processed then return
//      if (nextRecord == null) return null;
//
//      // Extract and validate attributes from the record
//      if (nextRecord.length != 5)
//      {
//        throw new Exception(LibUtils.getMsg("SYSLIB_CREDINFO_INIT_FROM_FILE_LINE_PARSE_ERR", "Incorrect number of csv fields"));
//      }
//      String tenant = nextRecord[0].trim();
//      String sysId = nextRecord[1].trim();
//      String credTargetUser = nextRecord[2].trim();
//      boolean isStatic = Boolean.parseBoolean(nextRecord[3].trim());
//      String authnMethod = nextRecord[4].trim(); // Not used, ignore
//      credInfo = createUpdatePendingCredInfoRecordFromCSVRecord(rUser, tenant, sysId, credTargetUser, isStatic);
//    }
//    catch (Exception e)
//    {
//      // On error log message but continue;
//      log.error(LibUtils.getMsg("SYSLIB_CREDINFO_INIT_FROM_FILE_LINE_ERR", e.getMessage()));
//      // Return non-null credInfo so calling loop will continue.
//      credInfo = new CredentialInfo(-1, "", "", "", true, "",
//                    "", null, null, null, SyncStatus.FAILED);
//    }
//    return credInfo;
//  }
//
//  /*
//   * NOTE: No longer used (but double check)
//   *       Only called from csvReadLineAndCreateCredInfoRecord() which is only called from credInfoInitFromFile()
//   * Create or update a CredInfo record with status of PENDING.
//   * Called when service is starting up and CredInfo records are being initialized by reading csv data from a file.
//   *
//   * From the record in the file we have some of the primary key values for table: tenant, sysId, isStatic
//   * Most of the other values (has_credentials, has_pki_keys, etc.) will be filled in from SK during a sync.
//   *
//   * But we still need to figure out values for tapisUser, hostLoginUser and loginUserMapping
//   * tapisUser is fairly straightforward, see below. For others:
//   *
//   * Two cases:
//   *    a. CredInfo in the DB:
//   *         loginUserMapping : from DB, might be null
//   *         hostLoginUser : if isStatic=true use effectiveUserId from system
//   *                         if isStatic=false and loginUserMapping!=null, use loginUserMapping from the DB
//   *                         if isStatic=false and loginUserMapping=null, use credTargetUser from the record
//   *    b. CredInfo not in DB:
//   *         loginUserMapping : not available, use null
//   *         hostLoginUser : if isStatic=true use effectiveUserId from system
//   *                         if isStatic=false use credTargetUser from the record
//   */
//  private CredentialInfo createUpdatePendingCredInfoRecordFromCSVRecord(ResourceRequestUser rUser, String tenant, String sysId,
//                                                                        String credTargetUser, boolean isStatic)
//  {
//    String opName = "createUpdatePendingCredInfoRecordFromCSVRecord";
//    CredentialInfo credInfo;
//    // Fetch the system, we will use the seqId and owner
//    TSystem sys = dao.getSystem(tenant, sysId); // For seqId, owner
//
//    // Compute tapisUser, hostLoginUser and loginUserMapping
//    String tapisUser, hostLoginUser, loginUserMapping;
//    // tapisUser.
//    // For dynamic always credTargetUser.
//    // For static use system owner, that is who will most likely have registered the credential.
//    //   In practice, if it was not the owner, but instead it was a tenant admin, for example, it should not matter
//    //   since anyone using the system will get the credential for the static effUserId.
//    if (!isStatic) tapisUser = credTargetUser; else tapisUser = sys.getOwner();
//
//    // We are mutating a CredInfo record so synchronize around the class
//    synchronized (CredUtils.class)
//    {
//      CredentialInfo credInfoDB = dao.getCredInfo(sys.getTenant(), sys.getId(), tapisUser, isStatic);
//      if (credInfoDB != null)
//      {
//        // Record is already in the DB, just need to update status to PENDING
//        credInfo = updateCredInfoStatus(rUser, credInfoDB, SyncStatus.PENDING, opName);
//      }
//      else
//      {
//        // No record in DB, create one with status of PENDING.
//        // loginUserMapping and tms attributes not available, use null
//        loginUserMapping = null;
//
//        // Determine hostLoginUser. If dynamic, credTargetUser, if static, system effectiveUserId
//        hostLoginUser = determineHostLoginUser(isStatic, sys.getEffectiveUserId(), nullLoginUserMapping, credTargetUser);
//
//        // Create and persist the record
//        credInfo = new CredentialInfo(sys.getSeqId(), sys.getTenant(), sys.getId(), tapisUser, isStatic, hostLoginUser,
//                        loginUserMapping, nullLoginUserMapping, nullTmsResourceProvider, nullTmsResourceProviderAccount,
//                        SyncStatus.PENDING);
//        credInfo = dao.createCredInfo(rUser, credInfo);
//      }
//    }
//    return credInfo;
//  }

  /*
   * Update CredentialInfo to FAILED
   * Check that transition from current status to new status is allowed.
   */
  private void updateCredInfoToFailed(ResourceRequestUser rUser, CredentialInfo credInfo, String errorMsg)
  {
    String opName = "updateCredInfoToFailed";
    SyncStatus oldSyncStatus = credInfo.getSyncStatus();
    SyncStatus newSyncStatus = SyncStatus.FAILED;
    log.trace(LibUtils.getMsgAuth("SYSLIB_CREDINFO_STAT_CHANGE", rUser, credInfo.getTenant(), credInfo.getSystemId(),
          credInfo.getTapisUser(), credInfo.getHostLoginUser(), credInfo.isStatic(), oldSyncStatus, newSyncStatus, opName));
    // Validate transition from current state to new state
    CredInfoFSM.checkForAllowedTransition(rUser, oldSyncStatus, newSyncStatus);
    // Update CredInfo attributes
    LocalDateTime updated = TapisUtils.getUTCTimeNow();
    credInfo.setSyncFailed(updated.toInstant(ZoneOffset.UTC));
    credInfo.setSyncFailMessage(errorMsg);
    credInfo.incrementSyncFailCount();
    credInfo.setSyncStatus(newSyncStatus);
    credInfo.setUpdated(updated.toInstant(ZoneOffset.UTC));
    // Persist the update
    dao.updateCredInfoRecord(credInfo, updated);
  }

  /**
   * Given CredentialInfo record call SK to get latest data.
   * The given credInfo object is updated and returned.
   * Attributes updated: hasCredentials, hasPassword, hasPkiKeys, hasAccessKey, hasToken, hasTmsKeys
   * No exceptions are caught.
   *
   * @param rUser ResourceRequest user, for logging purposes
   * @param credInfo CredentialInfo object with current data from Systems server datastore
   * @throws TapisClientException - on SK error
   * @throws TapisException - on getSKClient error
   */
  private CredentialInfo readCredInfoFromSK(ResourceRequestUser rUser, CredentialInfo credInfo)
        throws TapisClientException, TapisException
  {
    boolean hasCredentials, hasPassword, hasPkiKeys, hasAccessKey, hasToken, hasTmsKeys;
    String tenant = credInfo.getTenant();
    String credTargetUser = credInfo.getCredTargetUser();
    String systemId = credInfo.getSystemId();
    boolean isStatic = credInfo.isStatic();
    TSystem.AuthnMethod defaultAuthnMethod= dao.getSystemDefaultAuthnMethod(tenant, systemId);
    // Construct basic SK secret parameters
    // Establish secret type ("system") and secret name ("S1")
    var sParms = new SKSecretReadParms(SecretType.System).setSecretName(TOP_LEVEL_SECRET_NAME);

    // Fill in systemId and targetUserPath for the path to the secret.
    String targetUserPath = getTargetUserSecretPath(credTargetUser, isStatic);

    // Set tenant, system and user associated with the secret.
    // These values are used to build the vault path to the secret.
    sParms.setTenant(tenant).setSysId(systemId).setSysUser(targetUserPath);

    // NOTE: For secrets of type "system" setUser value not used in the path, but SK requires that it be set.
    sParms.setUser(credTargetUser);

    Map<String, String> dataMap;
    SkSecret skSecret;
    // PASSWORD
    // Attempt to read the secret, if not found (404) that is OK, but any other exception is an SK error.
    sParms.setKeyType(KeyType.password);
    skSecret = sysUtils.getSKClient(rUser).readSecret(sParms);
    if (skSecret == null) hasPassword = false;
    else
    {
      dataMap = skSecret.getSecretMap();
      if (dataMap == null) hasPassword = false;
      else hasPassword = !StringUtils.isBlank(dataMap.get(SK_KEY_PASSWORD));
    }
    // PKI_KEYS
    sParms.setKeyType(KeyType.sshkey);
    skSecret = sysUtils.getSKClient(rUser).readSecret(sParms);
    if (skSecret == null) hasPkiKeys = false;
    else
    {
      dataMap = skSecret.getSecretMap();
      if (dataMap == null) hasPkiKeys = false;
      else hasPkiKeys = !StringUtils.isBlank(dataMap.get(SK_KEY_PRIVATE_KEY));
    }
    // ACCESS_KEY
    sParms.setKeyType(KeyType.accesskey);
    skSecret = sysUtils.getSKClient(rUser).readSecret(sParms);
    if (skSecret == null) hasAccessKey = false;
    else
    {
      dataMap = skSecret.getSecretMap();
      if (dataMap == null) hasAccessKey = false;
      else hasAccessKey = !StringUtils.isBlank(dataMap.get(SK_KEY_ACCESS_KEY));
    }
    // TOKEN
    sParms.setKeyType(KeyType.token);
    skSecret = sysUtils.getSKClient(rUser).readSecret(sParms);
    if (skSecret == null) hasToken = false;
    else
    {
      dataMap = skSecret.getSecretMap();
      if (dataMap == null) hasToken = false;
      else hasToken = !StringUtils.isBlank(dataMap.get(SK_KEY_ACCESS_TOKEN));
    }
    // TMS_KEYS
    sParms.setKeyType(KeyType.tmskey);
    skSecret = sysUtils.getSKClient(rUser).readSecret(sParms);
    if (skSecret == null) hasTmsKeys = false;
    else
    {
      dataMap = skSecret.getSecretMap();
      if (dataMap == null) hasTmsKeys = false;
      else hasTmsKeys = !StringUtils.isBlank(dataMap.get(SK_KEY_TMS_PRIVATE_KEY));
    }

    // Determine if credentials are registered for defaultAuthnMethod of the system
    hasCredentials = (TSystem.AuthnMethod.PASSWORD.equals(defaultAuthnMethod) && hasPassword) ||
          (TSystem.AuthnMethod.PKI_KEYS.equals(defaultAuthnMethod) && hasPkiKeys) ||
          (TSystem.AuthnMethod.ACCESS_KEY.equals(defaultAuthnMethod) && hasAccessKey) ||
          (TSystem.AuthnMethod.TOKEN.equals(defaultAuthnMethod) && hasToken);
    // Update the CredentialInfo object
    credInfo.setHasCredentials(hasCredentials);
    credInfo.setHasPassword(hasPassword);
    credInfo.setHasPkiKeys(hasPkiKeys);
    credInfo.setHasAccessKey(hasAccessKey);
    credInfo.setHasToken(hasToken);
    credInfo.setHasTmsKeys(hasTmsKeys);
    return credInfo;
  }

  /**
   * Method to write credentials to SK.
   * Provided CredentialInfo object is updated by reading data from SK and then returned.
   * Following CredentialInfo attributes need updating based on current SK data:
   *   hasCredentials, hasPassword, hasPkiKeys, hasAccessKey, hasToken, hasTmsKeys
   * <p>
   * When the Systems service calls SK to create secrets it calls with a JWT as itself,
   *   jwtTenantId = admin tenant (Site Tenant Admin)
   *   jwtUserId = TapisConstants.SERVICE_NAME_SYSTEMS ("systems")
   *   and AccountType = TapisThreadContext.AccountType.service
   * <p>
   * For Systems the secret needs to be scoped by the tenant associated with the system,
   *   the system id, the target user (i.e. the user associated with the secret) and
   *   whether the effectiveUserId is static or dynamic.
   *   This provides for separate namespaces for the two cases, so there will be no conflict if a static
   *      user and dynamic (i.e. ${apiUserId}) user happen to have the same value.
   * <p>
   * The target user may be a Tapis user or login user associated with the host.
   * Secrets for a system follow the format
   *   secret/tapis/tenant/<tenant_id>/<system_id>/user/<static|dynamic>/<target_user>/<key_type>/S1
   * where tenant_id, system_id, user_id, key_type and <static|dynamic> are filled in at runtime.
   *   key_type is sshkey, password, accesskey, token, tmskey or cert
   *   and S1 is the reserved SecretName associated with the Systems.
   * Hence, the following code
   *     new SKSecretWriteParms(SecretType.System).setSecretName(TOP_LEVEL_SECRET_NAME)
   *     sParms.setSysId(systemId).setSysUser(targetUserPath)
   *     skClient.writeSecret(reqPayloadTenant, getServiceUserId(), sParms);
   * <p>
   * In the SKClient code the tenant value in SKSecretWriteParms is ignored.
   * See method writeSecret(String tenant, String user, SKSecretWriteParms parms) in SKClient.java
   * SK uses tenant from payload when constructing the full path for the secret. User from payload not used.

   * @param rUser - ResourceRequestUser containing tenant, user and request info
   * @param credential - the Credential
   * @param system - Tapis system
   * @param credTargetUser - User associated with the credential
   * @param isStatic - indicates if effectiveUserId is static or dynamic
   * @throws TapisSecurityException on SK error
   */
  private CredentialInfo writeAndSyncCredInfoToSK(ResourceRequestUser rUser, Credential credential, CredentialInfo credInfo,
                                        TSystem system, String credTargetUser, boolean isStatic)
          throws TapisSecurityException
  {
    // Set some variables for convenience and clarity
    String oboUser = rUser.getOboUserId();
    String tenant = system.getTenant();
    String systemId = system.getId();
    AuthnMethod defaultAuthnMethod = system.getDefaultAuthnMethod();

    // Flags used for building CredentialInfo
    boolean hasCredentials;
    Boolean hasPassword = null, hasPkiKeys = null, hasAccessKey = null, hasToken = null, hasTmsKeys = null;

    // Surround all SK related code in a try block. Catch any SK errors and throw a TapisSecurityException
    try
    {
      // Persist the credential data to SK
      // Construct basic SK secret parameters including tenant, system and Tapis user for credential
      // Establish secret type ("system") and secret name ("S1")
      var sParms = new SKSecretWriteParms(SecretType.System).setSecretName(TOP_LEVEL_SECRET_NAME);
      // Fill in systemId and targetUserPath for the path to the secret.
      String targetUserPath = getTargetUserSecretPath(credTargetUser, isStatic);
      sParms.setSysId(systemId).setSysUser(targetUserPath);
      // Map used to store secret data when writing to SK
      Map<String, String> dataMap;

      // NOTE: For secrets of type "system" the oboUser in the writeSecret() calls is not used in the path,
      //       but SK requires that it be set. The oboTenant is used in the path for the secret.
      // Check for each secret type and write values if they are present
      // Note that multiple secrets may be present.
      // Store password if present
      if (!StringUtils.isBlank(credential.getPassword()))
      {
        dataMap = new HashMap<>();
        sParms.setKeyType(KeyType.password);
        dataMap.put(SK_KEY_PASSWORD, credential.getPassword());
        sParms.setData(dataMap);
        // First 2 parameters correspond to tenant and user from request payload
        // Tenant is used in constructing full path for secret, user is not used.
        sysUtils.getSKClient(rUser).writeSecret(tenant, oboUser, sParms);
        hasPassword = true;
      }
      // Store PKI keys if both present
      if (!StringUtils.isBlank(credential.getPublicKey()) && !StringUtils.isBlank(credential.getPublicKey()))
      {
        dataMap = new HashMap<>();
        sParms.setKeyType(KeyType.sshkey);
        dataMap.put(SK_KEY_PUBLIC_KEY, credential.getPublicKey());
        dataMap.put(SK_KEY_PRIVATE_KEY, credential.getPrivateKey());
        sParms.setData(dataMap);
        sysUtils.getSKClient(rUser).writeSecret(tenant, oboUser, sParms);
        hasPkiKeys = true;
      }
      // Store Access key and secret if both present
      if (!StringUtils.isBlank(credential.getAccessKey()) && !StringUtils.isBlank(credential.getAccessSecret()))
      {
        dataMap = new HashMap<>();
        sParms.setKeyType(KeyType.accesskey);
        dataMap.put(SK_KEY_ACCESS_KEY, credential.getAccessKey());
        dataMap.put(SK_KEY_ACCESS_SECRET, credential.getAccessSecret());
        sParms.setData(dataMap);
        sysUtils.getSKClient(rUser).writeSecret(tenant, oboUser, sParms);
        hasAccessKey = true;
      }
      // Store Access token and Refresh token if both present
      if (!StringUtils.isBlank(credential.getAccessToken()) && !StringUtils.isBlank(credential.getRefreshToken()))
      {
        dataMap = new HashMap<>();
        sParms.setKeyType(KeyType.token);
        dataMap.put(SK_KEY_ACCESS_TOKEN, credential.getAccessToken());
        dataMap.put(SK_KEY_REFRESH_TOKEN, credential.getRefreshToken());
        sParms.setData(dataMap);
        sysUtils.getSKClient(rUser).writeSecret(tenant, oboUser, sParms);
        hasToken = true;
      }
      // Store TmsKeys if both public and private keys are present
      if (!StringUtils.isBlank(credential.getTmsPrivateKey()) && !StringUtils.isBlank(credential.getTmsPublicKey()))
      {
        dataMap = new HashMap<>();
        sParms.setKeyType(KeyType.tmskey);
        dataMap.put(SK_KEY_TMS_PUBLIC_KEY, credential.getTmsPublicKey());
        dataMap.put(SK_KEY_TMS_PRIVATE_KEY, credential.getTmsPrivateKey());
        dataMap.put(SK_KEY_TMS_FINGERPRINT, credential.getTmsFingerprint());
        sParms.setData(dataMap);
        sysUtils.getSKClient(rUser).writeSecret(tenant, oboUser, sParms);
        hasTmsKeys = true;
      }
      // NOTE if necessary handle ssh certificate when supported

      // Determine CredentialInfo properties that are based on SK and not set above
      // For each case check to see if not set above. If not then read from SK and set it
      var sReadParms = new SKSecretReadParms(SecretType.System).setSecretName(TOP_LEVEL_SECRET_NAME);
      sReadParms.setTenant(tenant).setSysId(systemId).setSysUser(targetUserPath);
      sReadParms.setUser(credTargetUser);

      SkSecret skSecret;
      // PASSWORD
      if (hasPassword == null)
      {
        // Attempt to read the secret, if not found (404) that is OK, but any other exception is an SK error.
        sParms.setKeyType(KeyType.password);
        skSecret = sysUtils.getSKClient(rUser).readSecret(sReadParms);
        if (skSecret == null) hasPassword = false;
        else
        {
          dataMap = skSecret.getSecretMap();
          if (dataMap == null) hasPassword = false;
          else hasPassword = !StringUtils.isBlank(dataMap.get(SK_KEY_PASSWORD));
        }
      }
      // PKI_KEYS
      if (hasPkiKeys == null)
      {
        sReadParms.setKeyType(KeyType.sshkey);
        skSecret = sysUtils.getSKClient(rUser).readSecret(sReadParms);
        if (skSecret == null) hasPkiKeys = false;
        else
        {
          dataMap = skSecret.getSecretMap();
          if (dataMap == null) hasPkiKeys = false;
          else hasPkiKeys = !StringUtils.isBlank(dataMap.get(SK_KEY_PRIVATE_KEY));
        }
      }
      // ACCESS_KEY
      if (hasAccessKey == null)
      {
        sReadParms.setKeyType(KeyType.accesskey);
        skSecret = sysUtils.getSKClient(rUser).readSecret(sReadParms);
        if (skSecret == null) hasAccessKey = false;
        else
        {
          dataMap = skSecret.getSecretMap();
          if (dataMap == null) hasAccessKey = false;
          else hasAccessKey = !StringUtils.isBlank(dataMap.get(SK_KEY_ACCESS_KEY));
        }
      }
      // TOKEN
      if (hasToken == null)
      {
        sReadParms.setKeyType(KeyType.token);
        skSecret = sysUtils.getSKClient(rUser).readSecret(sReadParms);
        if (skSecret == null) hasToken = false;
        else
        {
          dataMap = skSecret.getSecretMap();
          if (dataMap == null) hasToken = false;
          else hasToken = !StringUtils.isBlank(dataMap.get(SK_KEY_ACCESS_TOKEN));
        }
      }
      // TMS_KEYS
      if (hasTmsKeys == null)
      {
        sReadParms.setKeyType(KeyType.tmskey);
        skSecret = sysUtils.getSKClient(rUser).readSecret(sReadParms);
        if (skSecret == null) hasTmsKeys = false;
        else
        {
          dataMap = skSecret.getSecretMap();
          if (dataMap == null) hasTmsKeys = false;
          else hasTmsKeys = !StringUtils.isBlank(dataMap.get(SK_KEY_TMS_PRIVATE_KEY));
        }
      }
    }
    catch ( TapisException | TapisClientException te) { throw new TapisSecurityException(te); }

    // Determine if credentials are registered for defaultAuthnMethod of the system
    hasCredentials = (AuthnMethod.PASSWORD.equals(defaultAuthnMethod) && hasPassword) ||
            (AuthnMethod.PKI_KEYS.equals(defaultAuthnMethod) && hasPkiKeys) ||
            (AuthnMethod.ACCESS_KEY.equals(defaultAuthnMethod) && hasAccessKey) ||
            (AuthnMethod.TOKEN.equals(defaultAuthnMethod) && hasToken) ||
            (AuthnMethod.TMS_KEYS.equals(defaultAuthnMethod) && hasTmsKeys);

    // Update the provided CredentialInfo object
    credInfo.setHasCredentials(hasCredentials);
    credInfo.setHasPassword(hasPassword);
    credInfo.setHasPkiKeys(hasPkiKeys);
    credInfo.setHasAccessKey(hasAccessKey);
    credInfo.setHasToken(hasToken);
    credInfo.setHasTmsKeys(hasTmsKeys);
    return credInfo;
  }

  /**
   * Remove all secrets from SK for given target user, tenant and system
   * @param rUser - ResourceRequestUser containing tenant, user and request info
   * @param system - Tapis system
   * @param credTargetUser - User associated with the credential
   * @param isStatic - indicates if effectiveUserId is static or dynamic
   * @return 1 if secrets removed, 0 if no secrets removed
   * @throws TapisSecurityException on SK error
   */
  private int removeSKSecrets(ResourceRequestUser rUser, TSystem system, String credTargetUser, boolean isStatic)
          throws TapisSecurityException
  {
    // Set some variables for convenience and clarity
    String oboUser = rUser.getOboUserId();
    String oboTenant = system.getTenant();
    String systemId = system.getId();
    // Remove SK records
    // Determine targetUserPath for the path to the secret.
    String targetUserPath = getTargetUserSecretPath(credTargetUser, isStatic);

    // Surround all SK related code in a try block. Catch any SK errors and throw a TapisSecurityException
    try
    {
      // Return 0 if credential does not exist
      var sMetaParms = new SKSecretMetaParms(SecretType.System).setSecretName(TOP_LEVEL_SECRET_NAME);
      // NOTE: For secrets of type "system" setUser value not used in the path, but SK requires that it be set.
      sMetaParms.setTenant(oboTenant).setUser(oboUser);
      sMetaParms.setSysId(systemId).setSysUser(targetUserPath);
      // NOTE: To be sure we know that the secret does not exist we need to check each key type
      //       By default keyType is sshkey which may not exist
      boolean secretNotFound = true;
      SkSecretVersionMetadata sksm;
      // Attempt to read the secret, if not found (404) that is OK, but any other exception is an SK error.
      sMetaParms.setKeyType(KeyType.password);
      try { sksm=sysUtils.getSKClient(rUser).readSecretMeta(sMetaParms); if (sksm!=null) secretNotFound = false; }
      catch (TapisClientException tce) { if (tce.getCode() != 404 ) throw tce; }

      sMetaParms.setKeyType(KeyType.sshkey);
      try { sksm=sysUtils.getSKClient(rUser).readSecretMeta(sMetaParms); if (sksm!=null) secretNotFound = false; }
      catch (TapisClientException tce) { if (tce.getCode() != 404 ) throw tce; }

      sMetaParms.setKeyType(KeyType.accesskey);
      try { sksm=sysUtils.getSKClient(rUser).readSecretMeta(sMetaParms); if (sksm!=null) secretNotFound = false; }
      catch (TapisClientException tce) { if (tce.getCode() != 404 ) throw tce; }

      sMetaParms.setKeyType(KeyType.token);
      try { sksm=sysUtils.getSKClient(rUser).readSecretMeta(sMetaParms); if (sksm!=null) secretNotFound = false; }
      catch (TapisClientException tce) { if (tce.getCode() != 404 ) throw tce; }

      sMetaParms.setKeyType(KeyType.tmskey);
      try { sksm=sysUtils.getSKClient(rUser).readSecretMeta(sMetaParms); if (sksm!=null) secretNotFound = false; }
      catch (TapisClientException tce) { if (tce.getCode() != 404 ) throw tce; }

      if (secretNotFound) return 0;

      // Construct basic SK secret parameters and attempt to destroy each type of secret.
      // If destroy attempt throws an exception then log a message and continue.
      sMetaParms.setKeyType(KeyType.password);
      try {sysUtils.getSKClient(rUser).destroySecretMeta(sMetaParms);} catch (Exception e) { log.trace(e.getMessage()); }
      sMetaParms.setKeyType(KeyType.sshkey);
      try {sysUtils.getSKClient(rUser).destroySecretMeta(sMetaParms);} catch (Exception e) { log.trace(e.getMessage()); }
      sMetaParms.setKeyType(KeyType.accesskey);
      try {sysUtils.getSKClient(rUser).destroySecretMeta(sMetaParms);} catch (Exception e) { log.trace(e.getMessage()); }
      sMetaParms.setKeyType(KeyType.token);
      try {sysUtils.getSKClient(rUser).destroySecretMeta(sMetaParms);} catch (Exception e) { log.trace(e.getMessage()); }
      sMetaParms.setKeyType(KeyType.tmskey);
      try {sysUtils.getSKClient(rUser).destroySecretMeta(sMetaParms);} catch (Exception e) { log.trace(e.getMessage()); }
    }
    catch ( TapisException | TapisClientException te) { throw new TapisSecurityException(te); }
    return 1;
  }

  /*
   * Return segment of secret path for target user, including static or dynamic scope
   * Note that SK uses + rather than / to create sub-folders.
   */
  private static String getTargetUserSecretPath(String credTargetUser, boolean isStatic)
  {
    return String.format("%s+%s", isStatic ? "static" : "dynamic", credTargetUser);
  }

  /*
   * Simple wrapper to build a Credential object from a ReqCreateCredential
   */
  private static Credential buildCred(ReqCreateCredential r)
  {
    if (r == null) return null;
    return new Credential(null, r.getLoginUser(), r.getPassword(), r.getPrivateKey(), r.getPublicKey(),
            r.getAccessKey(), r.getAccessSecret(), r.getAccessToken(), r.getRefreshToken(), r.getCertificate(),
            null, null, null, r.getTmsResourceProvider(), r.getTmsResourceProviderAccount());
  }
}
